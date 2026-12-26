# frozen_string_literal: true

require "openssl"
require_relative "mini_redis"

# MiniRedis behind TLS, with a certificate of its own.
class TlsRedis < MiniRedis
  def initialize(**)
    key = OpenSSL::PKey::EC.generate("prime256v1")
    certificate = OpenSSL::X509::Certificate.new
    certificate.version = 2
    certificate.serial = 1
    certificate.subject = certificate.issuer = OpenSSL::X509::Name.parse("/CN=127.0.0.1")
    certificate.public_key = key
    certificate.not_before = Time.now - 60
    certificate.not_after = Time.now + 3_600
    certificate.sign(key, OpenSSL::Digest.new("SHA256"))
    @context = OpenSSL::SSL::SSLContext.new
    @context.cert = certificate
    @context.key = key
    super
  end

  # Writes on the TCP connections, underneath TLS.
  def push_unencrypted(bytes)
    @mutex.synchronize { @clients.dup }.each { |socket| socket.write(bytes) rescue nil }
  end

  private

  def serve(socket)
    tls = OpenSSL::SSL::SSLSocket.new(socket, @context)
    tls.sync_close = true
    tls.accept
    super(tls)
  rescue OpenSSL::SSL::SSLError
    socket.close
  end
end
