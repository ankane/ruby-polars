module Polars
  module Utils
    def self.issue_deprecation_warning(message)
      issue_warning(message, :deprecated)
    end

    def self.deprecated(message)
      issue_deprecation_warning(message)
    end
  end
end
