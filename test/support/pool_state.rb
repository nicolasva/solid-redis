# frozen_string_literal: true

# Looks inside a pool: how many clients it has created, and how many are free.
module PoolState
  module_function

  # @created is that of the versions before 1.0.14, which must fail these tests
  # for the right reason.
  def created(pool)
    pool.instance_variable_get(:@slots)&.length || pool.instance_variable_get(:@created)
  end

  def free(pool)
    pool.instance_variable_get(:@available).length
  end
end
