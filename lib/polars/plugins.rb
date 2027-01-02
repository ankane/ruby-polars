module Polars
  module Plugins
    # Register a plugin function.
    # See the [user guide](https://docs.pola.rs/user-guide/plugins/expr_plugins)
    # for more information about plugins.
    #
    # @param plugin_path [String]
    #   Path to the plugin package. Accepts either the file path to the dynamic library
    #   file or the path to the directory containing it.
    # @param function_name [String]
    #   The name of the Rust function to register.
    # @param args [Expr]
    #   The arguments passed to this function. These get passed to the `input`
    #   argument on the Rust side, and have to be expressions (or be convertible
    #   to expressions).
    # @param kwargs [Hash]
    #   Non-expression arguments to the plugin function. These must be
    #   JSON serializable.
    # @param is_elementwise [Boolean]
    #   Indicate that the function operates on scalars only. This will potentially
    #   trigger fast paths.
    # @param changes_length [Boolean]
    #   Indicate that the function will change the length of the expression.
    #   For example, a `unique` or `slice` operation.
    # @param returns_scalar [Boolean]
    #   Automatically explode on unit length if the function ran as final aggregation.
    #   This is the case for aggregations like `sum`, `min`, `covariance` etc.
    # @param cast_to_supertype [Boolean]
    #   Cast the input expressions to their supertype.
    # @param input_wildcard_expansion [Boolean]
    #   Expand wildcard expressions before executing the function.
    # @param pass_name_to_apply [Boolean]
    #   If set to `true`, the `Series` passed to the function in a group-by operation
    #   will ensure the name is set. This is an extra heap allocation per group.
    # @param use_abs_path [Boolean]
    #   If set to `true`, the path will be resolved to an absolute path.
    #   The path to the dynamic library is relative to the virtual environment by
    #   default.
    #
    # @return [Expr]
    #
    # @note
    #   This is highly unsafe as this will call the C function loaded by
    #   `plugin::function_name`.
    #
    #   The parameters you set dictate how Polars will handle the function.
    #   Make sure they are correct!
    def register_plugin_function(
      plugin_path:,
      function_name:,
      args:,
      kwargs: nil,
      is_elementwise: false,
      changes_length: false,
      returns_scalar: false,
      cast_to_supertype: false,
      input_wildcard_expansion: false,
      pass_name_to_apply: false,
      use_abs_path: false
    )
      rbexprs = Utils.parse_into_list_of_expressions(args)
      serialized_kwargs = _serialize_kwargs(kwargs)
      plugin_path = _resolve_plugin_path(plugin_path, use_abs_path: use_abs_path)

      Utils.wrap_expr(
        Plr.register_plugin_function(
          plugin_path.to_s,
          function_name,
          rbexprs,
          serialized_kwargs,
          is_elementwise,
          input_wildcard_expansion,
          returns_scalar,
          cast_to_supertype,
          pass_name_to_apply,
          changes_length
        )
      )
    end

    private

    def _serialize_kwargs(kwargs)
      if !kwargs || kwargs.empty?
        return "".b
      end

      raise Todo
    end

    def _resolve_plugin_path(path, use_abs_path: false)
      if File.file?(path)
        return _resolve_file_path(path, use_abs_path: use_abs_path)
      end

      raise Todo
    end

    def _resolve_file_path(path, use_abs_path: false)
      if use_abs_path
        File.expand_path(path)
      else
        raise Todo
      end
    end
  end
end
