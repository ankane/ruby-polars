module Polars
  # @private
  REGISTRY = {}

  # Register the extension type for the given extension name.
  #
  # @note
  #   This functionality is currently considered **unstable**. It may be
  #   changed at any point without it being considered a breaking change.
  #
  # @return [nil]
  def self.register_extension_type(
    ext_name,
    ext_class = nil,
    as_storage: false
  )
    if REGISTRY.key?(ext_name)
      msg = "extension type '#{ext_name}' is already registered"
      raise ArgumentError, msg
    end

    if as_storage
      raise "cannot specify ext_class when as_storage is true" unless ext_class.nil?
      REGISTRY[ext_name] = "storage"
      Plr._register_extension_type(ext_name, nil)
    else
      raise "as_storage must be false when ext_class is provided" if as_storage
      raise unless ext_class.is_a?(Class)
      raise unless ext_class < BaseExtension
      REGISTRY[ext_name] = ext_class
      Plr._register_extension_type(ext_name, ext_class)
    end
  end

  # Unregister the extension type for the given extension name.
  #
  # @note
  #   This functionality is currently considered **unstable**. It may be
  #   changed at any point without it being considered a breaking change.
  #
  # @return [nil]
  def self.unregister_extension_type(ext_name)
    raise unless REGISTRY.delete(ext_name)
    Plr._unregister_extension_type(ext_name)
  end

  # Get the extension type class for the given extension name.
  #
  # If an extension is registered to be passed through as storage, this returns
  # the string "storage".
  #
  # @note
  #   This functionality is currently considered **unstable**. It may be
  #   changed at any point without it being considered a breaking change.
  #
  # @return [Object]
  def self.get_extension_type(ext_name)
    REGISTRY.fetch(ext_name)
  end
end
