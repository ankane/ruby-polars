module Polars
  # Expressions that can be used in various contexts.
  class Expr
    # @private
    attr_accessor :_rbexpr

    # @private
    def self._from_rbexpr(rbexpr)
      expr = Expr.allocate
      expr._rbexpr = rbexpr
      expr
    end

    # Returns a string representing the Expr.
    #
    # @return [String]
    def to_s
      _rbexpr.to_str
    end
    alias_method :inspect, :to_s

    # Bitwise XOR.
    #
    # @return [Expr]
    def ^(other)
      other = Utils.parse_into_expression(other)
      wrap_expr(_rbexpr.xor_(other))
    end

    # Bitwise AND.
    #
    # @return [Expr]
    def &(other)
      other = Utils.parse_into_expression(other)
      wrap_expr(_rbexpr.and_(other))
    end

    # Bitwise OR.
    #
    # @return [Expr]
    def |(other)
      other = Utils.parse_into_expression(other)
      wrap_expr(_rbexpr.or_(other))
    end

    # Performs addition.
    #
    # @return [Expr]
    def +(other)
      wrap_expr(_rbexpr + _to_rbexpr(other))
    end

    # Performs subtraction.
    #
    # @return [Expr]
    def -(other)
      wrap_expr(_rbexpr - _to_rbexpr(other))
    end

    # Performs multiplication.
    #
    # @return [Expr]
    def *(other)
      wrap_expr(_rbexpr * _to_rbexpr(other))
    end

    # Performs division.
    #
    # @return [Expr]
    def /(other)
      wrap_expr(_rbexpr / _to_rbexpr(other))
    end

    # Returns the modulo.
    #
    # @return [Expr]
    def %(other)
      wrap_expr(_rbexpr % _to_rbexpr(other))
    end

    # Raises to the power of exponent.
    #
    # @return [Expr]
    def **(power)
      exponent = Utils.parse_into_expression(power)
      wrap_expr(_rbexpr.pow(exponent))
    end

    # Greater than or equal.
    #
    # @return [Expr]
    def >=(other)
      wrap_expr(_rbexpr.gt_eq(_to_expr(other)._rbexpr))
    end

    # Less than or equal.
    #
    # @return [Expr]
    def <=(other)
      wrap_expr(_rbexpr.lt_eq(_to_expr(other)._rbexpr))
    end

    # Equal.
    #
    # @return [Expr]
    def ==(other)
      wrap_expr(_rbexpr.eq(_to_expr(other)._rbexpr))
    end

    # Not equal.
    #
    # @return [Expr]
    def !=(other)
      wrap_expr(_rbexpr.neq(_to_expr(other)._rbexpr))
    end

    # Less than.
    #
    # @return [Expr]
    def <(other)
      wrap_expr(_rbexpr.lt(_to_expr(other)._rbexpr))
    end

    # Greater than.
    #
    # @return [Expr]
    def >(other)
      wrap_expr(_rbexpr.gt(_to_expr(other)._rbexpr))
    end

    # Performs boolean not.
    #
    # @return [Expr]
    def !
      is_not
    end
    alias_method :~, :!

    # Performs negation.
    #
    # @return [Expr]
    def -@
      wrap_expr(_rbexpr.neg)
    end

    # Read a serialized expression from a file.
    #
    # @param source [Object]
    #   Path to a file or a file-like object (by file-like object, we refer to
    #   objects that have a `read` method, such as a file handler or `StringIO`).
    #
    # @return [Expr]
    #
    # @note
    #   This function uses  marshaling if the logical plan contains Ruby UDFs,
    #   and as such inherits the security implications. Deserializing can execute
    #   arbitrary code, so it should only be attempted on trusted data.
    #
    # @note
    #   Serialization is not stable across Polars versions: a LazyFrame serialized
    #   in one Polars version may not be deserializable in another Polars version.
    #
    # @example
    #   expr = Polars.col("foo").sum.over("bar")
    #   bytes = expr.meta.serialize
    #   Polars::Expr.deserialize(StringIO.new(bytes))
    #   # => col("foo").sum().over([col("bar")])
    def self.deserialize(source)
      raise Todo unless RbExpr.respond_to?(:deserialize_binary)

      if Utils.pathlike?(source)
        source = Utils.normalize_filepath(source)
      end

      deserializer = RbExpr.method(:deserialize_binary)

      _from_rbexpr(deserializer.(source))
    end

    # Cast to physical representation of the logical dtype.
    #
    # @return [Expr]
    #
    # @example
    #   Polars::DataFrame.new({"vals" => ["a", "x", nil, "a"]}).with_columns(
    #     [
    #       Polars.col("vals").cast(Polars::Categorical),
    #       Polars.col("vals")
    #         .cast(Polars::Categorical)
    #         .to_physical
    #         .alias("vals_physical")
    #     ]
    #   )
    #   # =>
    #   # shape: (4, 2)
    #   # ┌──────┬───────────────┐
    #   # │ vals ┆ vals_physical │
    #   # │ ---  ┆ ---           │
    #   # │ cat  ┆ u32           │
    #   # ╞══════╪═══════════════╡
    #   # │ a    ┆ 0             │
    #   # │ x    ┆ 1             │
    #   # │ null ┆ null          │
    #   # │ a    ┆ 0             │
    #   # └──────┴───────────────┘
    def to_physical
      wrap_expr(_rbexpr.to_physical)
    end

    # Check if any boolean value in a Boolean column is `true`.
    #
    # @return [Boolean]
    #
    # @example
    #   df = Polars::DataFrame.new({"TF" => [true, false], "FF" => [false, false]})
    #   df.select(Polars.all.any)
    #   # =>
    #   # shape: (1, 2)
    #   # ┌──────┬───────┐
    #   # │ TF   ┆ FF    │
    #   # │ ---  ┆ ---   │
    #   # │ bool ┆ bool  │
    #   # ╞══════╪═══════╡
    #   # │ true ┆ false │
    #   # └──────┴───────┘
    def any(ignore_nulls: true)
      wrap_expr(_rbexpr.any(ignore_nulls))
    end

    # Check if all boolean values in a Boolean column are `true`.
    #
    # This method is an expression - not to be confused with
    # `Polars.all` which is a function to select all columns.
    #
    # @return [Boolean]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {"TT" => [true, true], "TF" => [true, false], "FF" => [false, false]}
    #   )
    #   df.select(Polars.col("*").all)
    #   # =>
    #   # shape: (1, 3)
    #   # ┌──────┬───────┬───────┐
    #   # │ TT   ┆ TF    ┆ FF    │
    #   # │ ---  ┆ ---   ┆ ---   │
    #   # │ bool ┆ bool  ┆ bool  │
    #   # ╞══════╪═══════╪═══════╡
    #   # │ true ┆ false ┆ false │
    #   # └──────┴───────┴───────┘
    def all(ignore_nulls: true)
      wrap_expr(_rbexpr.all(ignore_nulls))
    end

    # Return whether the column is empty.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # @param ignore_nulls [Boolean]
    #   If true a column containing only nulls will also be considered empty.
    #   The default is false.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [nil, nil]})
    #   df.select(
    #     a: Polars.col("x").is_empty,
    #     b: Polars.col("x").drop_nulls.is_empty,
    #     c: Polars.col("x").is_empty(ignore_nulls: true)
    #   )
    #   # =>
    #   # shape: (1, 3)
    #   # ┌───────┬──────┬──────┐
    #   # │ a     ┆ b    ┆ c    │
    #   # │ ---   ┆ ---  ┆ ---  │
    #   # │ bool  ┆ bool ┆ bool │
    #   # ╞═══════╪══════╪══════╡
    #   # │ false ┆ true ┆ true │
    #   # └───────┴──────┴──────┘
    def is_empty(ignore_nulls: false)
      wrap_expr(_rbexpr.is_empty(ignore_nulls))
    end

    # Return indices where expression evaluates `true`.
    #
    # @return [Expr]
    #
    # @note
    #   Modifies number of rows returned, so will fail in combination with other
    #   expressions. Use as only expression in `select` / `with_columns`.
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 1, 2, 1]})
    #   df.select((Polars.col("a") == 1).arg_true)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 0   │
    #   # │ 1   │
    #   # │ 3   │
    #   # └─────┘
    def arg_true
      wrap_expr(Plr.arg_where(_rbexpr))
    end

    # Compute the square root of the elements.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"values" => [1.0, 2.0, 4.0]})
    #   df.select(Polars.col("values").sqrt)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────────┐
    #   # │ values   │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.0      │
    #   # │ 1.414214 │
    #   # │ 2.0      │
    #   # └──────────┘
    def sqrt
      wrap_expr(_rbexpr.sqrt)
    end

    # Compute the cube root of the elements.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"values" => [1.0, 2.0, 4.0]})
    #   df.select(Polars.col("values").cbrt)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────────┐
    #   # │ values   │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.0      │
    #   # │ 1.259921 │
    #   # │ 1.587401 │
    #   # └──────────┘
    def cbrt
      wrap_expr(_rbexpr.cbrt)
    end

    # Compute the base 10 logarithm of the input array, element-wise.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"values" => [1.0, 2.0, 4.0]})
    #   df.select(Polars.col("values").log10)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────────┐
    #   # │ values  │
    #   # │ ---     │
    #   # │ f64     │
    #   # ╞═════════╡
    #   # │ 0.0     │
    #   # │ 0.30103 │
    #   # │ 0.60206 │
    #   # └─────────┘
    def log10
      log(10)
    end

    # Compute the exponential, element-wise.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"values" => [1.0, 2.0, 4.0]})
    #   df.select(Polars.col("values").exp)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────────┐
    #   # │ values   │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 2.718282 │
    #   # │ 7.389056 │
    #   # │ 54.59815 │
    #   # └──────────┘
    def exp
      wrap_expr(_rbexpr.exp)
    end

    # Compute the error function, element-wise.
    #
    # See [Wikipedia](https://en.wikipedia.org/wiki/Error_function).
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1, 0, 1]})
    #   df.select(Polars.col("a").erf)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌───────────┐
    #   # │ a         │
    #   # │ ---       │
    #   # │ f64       │
    #   # ╞═══════════╡
    #   # │ -0.842701 │
    #   # │ 0.0       │
    #   # │ 0.842701  │
    #   # └───────────┘
    def erf
      wrap_expr(_rbexpr.erf)
    end

    # Compute the complementary error function, element-wise.
    #
    # See [Wikipedia](https://en.wikipedia.org/wiki/Error_function).
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1, 0, 1]})
    #   df.select(Polars.col("a").erfc)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.842701 │
    #   # │ 1.0      │
    #   # │ 0.157299 │
    #   # └──────────┘
    def erfc
      wrap_expr(_rbexpr.erfc)
    end

    # Rename the output of an expression.
    #
    # @param name [String]
    #   New name.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, 3],
    #       "b" => ["a", "b", nil]
    #     }
    #   )
    #   df.select(
    #     [
    #       Polars.col("a").alias("bar"),
    #       Polars.col("b").alias("foo")
    #     ]
    #   )
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬──────┐
    #   # │ bar ┆ foo  │
    #   # │ --- ┆ ---  │
    #   # │ i64 ┆ str  │
    #   # ╞═════╪══════╡
    #   # │ 1   ┆ a    │
    #   # │ 2   ┆ b    │
    #   # │ 3   ┆ null │
    #   # └─────┴──────┘
    def alias(name)
      wrap_expr(_rbexpr.alias(name))
    end

    # Exclude certain columns from a wildcard/regex selection.
    #
    # You may also use regexes in the exclude list. They must start with `^` and end
    # with `$`.
    #
    # @param columns [Object]
    #   The name or datatype of the column(s) to exclude. Accepts regular expression
    #   input. Regular expressions should start with `^` and end with `$`.
    # @param more_columns [Array]
    #   Additional names or datatypes of columns to exclude, specified as positional
    #   arguments.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "aa" => [1, 2, 3],
    #       "ba" => ["a", "b", nil],
    #       "cc" => [nil, 2.5, 1.5]
    #     }
    #   )
    #   df.select(Polars.all.exclude("ba"))
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬──────┐
    #   # │ aa  ┆ cc   │
    #   # │ --- ┆ ---  │
    #   # │ i64 ┆ f64  │
    #   # ╞═════╪══════╡
    #   # │ 1   ┆ null │
    #   # │ 2   ┆ 2.5  │
    #   # │ 3   ┆ 1.5  │
    #   # └─────┴──────┘
    def exclude(columns, *more_columns)
      meta.as_selector.exclude(columns, *more_columns).as_expr
    end

    # Offers a structured way to apply a sequence of user-defined functions (UDFs).
    #
    # @param function [Object]
    #   Callable; will receive the expression as the first parameter,
    #   followed by any given args/kwargs.
    # @param args [Array]
    #   Arguments to pass to the UDF.
    # @param kwargs [Hash]
    #   Keyword arguments to pass to the UDF.
    #
    # @return [Object]
    #
    # @example
    #   extract_number = lambda do |expr|
    #     # Extract the digits from a string.
    #     expr.str.extract('\d+', group_index: 0).cast(Polars::Int64)
    #   end
    #
    #   scale_negative_even = lambda do |expr, n: 1|
    #     # Set even numbers negative, and scale by a user-supplied value.
    #     expr = Polars.when(expr % 2 == 0).then(-expr).otherwise(expr)
    #     expr * n
    #   end
    #
    #   df = Polars::DataFrame.new({"val" => ["a: 1", "b: 2", "c: 3", "d: 4"]})
    #   df.with_columns(
    #     udfs: Polars.col("val").pipe(extract_number).pipe(scale_negative_even, n: 5)
    #   )
    #   # =>
    #   # shape: (4, 2)
    #   # ┌──────┬──────┐
    #   # │ val  ┆ udfs │
    #   # │ ---  ┆ ---  │
    #   # │ str  ┆ i64  │
    #   # ╞══════╪══════╡
    #   # │ a: 1 ┆ 5    │
    #   # │ b: 2 ┆ -10  │
    #   # │ c: 3 ┆ 15   │
    #   # │ d: 4 ┆ -20  │
    #   # └──────┴──────┘
    def pipe(
      function,
      *args,
      **kwargs
    )
      function.(self, *args, **kwargs)
    end

    # Converts to another expression by calling `function`.
    #
    # Runs during the plan stage (unlike `pipe_with_schema`),
    # which means that the dytype of this expression is known.
    # This allows choosing a different expression depending on the dtype of the input,
    # including the metadata of extension types. This also means that any
    # exceptions raised by `function` will only be emitted during the plan stage.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed at any
    #   point without it being considered a breaking change.
    #
    # @param function [Object]
    #   Callable; will receive the expression as the first parameter and its
    #   resolved dtype as the second parameter. The returned expression takes the
    #   place of this expression, including its output name.
    #
    # @example Cast integer and string columns to float, but leave the other columns as-is.
    #   to_float_if_possible = lambda do |expr, dtype|
    #     if dtype.is_integer || dtype == Polars::String
    #       expr.cast(Polars::Float64)
    #     else
    #       expr
    #     end
    #   end
    #   df = Polars::DataFrame.new(
    #     {"a" => [1, 2], "b" => ["1.0", "2.5"], "c" => [2.0, 3.0], "d" => [[1], [2, 3]]},
    #     schema: {
    #       "a" => Polars::Int64,
    #       "b" => Polars::String,
    #       "c" => Polars::Float32,
    #       "d" => Polars::List.new(Polars::Int64)
    #     }
    #   )
    #   df.select(Polars.all.pipe_with_dtype(to_float_if_possible))
    #   # =>
    #   # shape: (2, 4)
    #   # ┌─────┬─────┬─────┬───────────┐
    #   # │ a   ┆ b   ┆ c   ┆ d         │
    #   # │ --- ┆ --- ┆ --- ┆ ---       │
    #   # │ f64 ┆ f64 ┆ f32 ┆ list[i64] │
    #   # ╞═════╪═════╪═════╪═══════════╡
    #   # │ 1.0 ┆ 1.0 ┆ 2.0 ┆ [1]       │
    #   # │ 2.0 ┆ 2.5 ┆ 3.0 ┆ [2, 3]    │
    #   # └─────┴─────┴─────┴───────────┘
    def pipe_with_dtype(function)
      F.pipe_with_dtype([self], ->(inputs) { function.(*inputs[0]) })
    end

    # Negate a boolean expression.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [true, false, false],
    #       "b" => ["a", "b", nil]
    #     }
    #   )
    #   # =>
    #   # shape: (3, 2)
    #   # ┌───────┬──────┐
    #   # │ a     ┆ b    │
    #   # │ ---   ┆ ---  │
    #   # │ bool  ┆ str  │
    #   # ╞═══════╪══════╡
    #   # │ true  ┆ a    │
    #   # │ false ┆ b    │
    #   # │ false ┆ null │
    #   # └───────┴──────┘
    #
    # @example
    #   df.select(Polars.col("a").is_not)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌───────┐
    #   # │ a     │
    #   # │ ---   │
    #   # │ bool  │
    #   # ╞═══════╡
    #   # │ false │
    #   # │ true  │
    #   # │ true  │
    #   # └───────┘
    def is_not
      wrap_expr(_rbexpr.not_)
    end
    alias_method :not_, :is_not

    # Returns a boolean Series indicating which values are null.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, nil, 1, 5],
    #       "b" => [1.0, 2.0, Float::NAN, 1.0, 5.0]
    #     }
    #   )
    #   df.with_columns(Polars.all.is_null.name.suffix("_isnull"))
    #   # =>
    #   # shape: (5, 4)
    #   # ┌──────┬─────┬──────────┬──────────┐
    #   # │ a    ┆ b   ┆ a_isnull ┆ b_isnull │
    #   # │ ---  ┆ --- ┆ ---      ┆ ---      │
    #   # │ i64  ┆ f64 ┆ bool     ┆ bool     │
    #   # ╞══════╪═════╪══════════╪══════════╡
    #   # │ 1    ┆ 1.0 ┆ false    ┆ false    │
    #   # │ 2    ┆ 2.0 ┆ false    ┆ false    │
    #   # │ null ┆ NaN ┆ true     ┆ false    │
    #   # │ 1    ┆ 1.0 ┆ false    ┆ false    │
    #   # │ 5    ┆ 5.0 ┆ false    ┆ false    │
    #   # └──────┴─────┴──────────┴──────────┘
    def is_null
      wrap_expr(_rbexpr.is_null)
    end

    # Returns a boolean Series indicating which values are not null.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, nil, 1, 5],
    #       "b" => [1.0, 2.0, Float::NAN, 1.0, 5.0]
    #     }
    #   )
    #   df.with_columns(Polars.all.is_not_null.name.suffix("_not_null"))
    #   # =>
    #   # shape: (5, 4)
    #   # ┌──────┬─────┬────────────┬────────────┐
    #   # │ a    ┆ b   ┆ a_not_null ┆ b_not_null │
    #   # │ ---  ┆ --- ┆ ---        ┆ ---        │
    #   # │ i64  ┆ f64 ┆ bool       ┆ bool       │
    #   # ╞══════╪═════╪════════════╪════════════╡
    #   # │ 1    ┆ 1.0 ┆ true       ┆ true       │
    #   # │ 2    ┆ 2.0 ┆ true       ┆ true       │
    #   # │ null ┆ NaN ┆ false      ┆ true       │
    #   # │ 1    ┆ 1.0 ┆ true       ┆ true       │
    #   # │ 5    ┆ 5.0 ┆ true       ┆ true       │
    #   # └──────┴─────┴────────────┴────────────┘
    def is_not_null
      wrap_expr(_rbexpr.is_not_null)
    end

    # Returns a boolean Series indicating which values are finite.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "A" => [1.0, 2],
    #       "B" => [3.0, Float::INFINITY]
    #     }
    #   )
    #   df.select(Polars.all.is_finite)
    #   # =>
    #   # shape: (2, 2)
    #   # ┌──────┬───────┐
    #   # │ A    ┆ B     │
    #   # │ ---  ┆ ---   │
    #   # │ bool ┆ bool  │
    #   # ╞══════╪═══════╡
    #   # │ true ┆ true  │
    #   # │ true ┆ false │
    #   # └──────┴───────┘
    def is_finite
      wrap_expr(_rbexpr.is_finite)
    end

    # Returns a boolean Series indicating which values are infinite.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "A" => [1.0, 2],
    #       "B" => [3.0, Float::INFINITY]
    #     }
    #   )
    #   df.select(Polars.all.is_infinite)
    #   # =>
    #   # shape: (2, 2)
    #   # ┌───────┬───────┐
    #   # │ A     ┆ B     │
    #   # │ ---   ┆ ---   │
    #   # │ bool  ┆ bool  │
    #   # ╞═══════╪═══════╡
    #   # │ false ┆ false │
    #   # │ false ┆ true  │
    #   # └───────┴───────┘
    def is_infinite
      wrap_expr(_rbexpr.is_infinite)
    end

    # Returns a boolean Series indicating which values are NaN.
    #
    # @note
    #   Floating point `NaN` (Not A Number) should not be confused
    #   with missing data represented as `nil`.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, nil, 1, 5],
    #       "b" => [1.0, 2.0, Float::NAN, 1.0, 5.0]
    #     }
    #   )
    #   df.with_columns(Polars.col(Polars::Float64).is_nan.name.suffix("_isnan"))
    #   # =>
    #   # shape: (5, 3)
    #   # ┌──────┬─────┬─────────┐
    #   # │ a    ┆ b   ┆ b_isnan │
    #   # │ ---  ┆ --- ┆ ---     │
    #   # │ i64  ┆ f64 ┆ bool    │
    #   # ╞══════╪═════╪═════════╡
    #   # │ 1    ┆ 1.0 ┆ false   │
    #   # │ 2    ┆ 2.0 ┆ false   │
    #   # │ null ┆ NaN ┆ true    │
    #   # │ 1    ┆ 1.0 ┆ false   │
    #   # │ 5    ┆ 5.0 ┆ false   │
    #   # └──────┴─────┴─────────┘
    def is_nan
      wrap_expr(_rbexpr.is_nan)
    end

    # Returns a boolean Series indicating which values are not NaN.
    #
    # @note
    #   Floating point `NaN` (Not A Number) should not be confused
    #   with missing data represented as `nil`.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, nil, 1, 5],
    #       "b" => [1.0, 2.0, Float::NAN, 1.0, 5.0]
    #     }
    #   )
    #   df.with_columns(Polars.col(Polars::Float64).is_not_nan.name.suffix("_is_not_nan"))
    #   # =>
    #   # shape: (5, 3)
    #   # ┌──────┬─────┬──────────────┐
    #   # │ a    ┆ b   ┆ b_is_not_nan │
    #   # │ ---  ┆ --- ┆ ---          │
    #   # │ i64  ┆ f64 ┆ bool         │
    #   # ╞══════╪═════╪══════════════╡
    #   # │ 1    ┆ 1.0 ┆ true         │
    #   # │ 2    ┆ 2.0 ┆ true         │
    #   # │ null ┆ NaN ┆ false        │
    #   # │ 1    ┆ 1.0 ┆ true         │
    #   # │ 5    ┆ 5.0 ┆ true         │
    #   # └──────┴─────┴──────────────┘
    def is_not_nan
      wrap_expr(_rbexpr.is_not_nan)
    end

    # Count the number of values in this expression.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [8, 9, 10], "b" => [nil, 4, 4]})
    #   df.select(Polars.all.count)
    #   # =>
    #   # shape: (1, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ u32 ┆ u32 │
    #   # ╞═════╪═════╡
    #   # │ 3   ┆ 2   │
    #   # └─────┴─────┘
    def count
      wrap_expr(_rbexpr.count)
    end

    # Count the number of values in this expression.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [8, 9, 10], "b" => [nil, 4, 4]})
    #   df.select(Polars.all.len)
    #   # =>
    #   # shape: (1, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ u32 ┆ u32 │
    #   # ╞═════╪═════╡
    #   # │ 3   ┆ 3   │
    #   # └─────┴─────┘
    def len
      wrap_expr(_rbexpr.len)
    end
    alias_method :length, :len

    # Get a slice of this expression.
    #
    # @param offset [Integer]
    #   Start index. Negative indexing is supported.
    # @param length [Integer]
    #   Length of the slice. If set to `nil`, all rows starting at the offset
    #   will be selected.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [8, 9, 10, 11],
    #       "b" => [nil, 4, 4, 4]
    #     }
    #   )
    #   df.select(Polars.all.slice(1, 2))
    #   # =>
    #   # shape: (2, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ i64 ┆ i64 │
    #   # ╞═════╪═════╡
    #   # │ 9   ┆ 4   │
    #   # │ 10  ┆ 4   │
    #   # └─────┴─────┘
    def slice(offset, length = nil)
      if !offset.is_a?(Expr)
        offset = Polars.lit(offset)
      end
      if !length.is_a?(Expr)
        length = Polars.lit(length)
      end
      wrap_expr(_rbexpr.slice(offset._rbexpr, length._rbexpr))
    end

    # Append expressions.
    #
    # This is done by adding the chunks of `other` to this `Series`.
    #
    # @param other [Expr]
    #   Expression to append.
    # @param upcast [Boolean]
    #   Cast both `Series` to the same supertype.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [8, 9, 10],
    #       "b" => [nil, 4, 4]
    #     }
    #   )
    #   df.select(Polars.all.head(1).append(Polars.all.tail(1)))
    #   # =>
    #   # shape: (2, 2)
    #   # ┌─────┬──────┐
    #   # │ a   ┆ b    │
    #   # │ --- ┆ ---  │
    #   # │ i64 ┆ i64  │
    #   # ╞═════╪══════╡
    #   # │ 8   ┆ null │
    #   # │ 10  ┆ 4    │
    #   # └─────┴──────┘
    def append(other, upcast: true)
      other = Utils.parse_into_expression(other)
      wrap_expr(_rbexpr.append(other, upcast))
    end

    # Drop null values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [8, 9, 10, 11],
    #       "b" => [nil, 4.0, 4.0, Float::NAN]
    #     }
    #   )
    #   df.select(Polars.col("b").drop_nulls)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ b   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 4.0 │
    #   # │ 4.0 │
    #   # │ NaN │
    #   # └─────┘
    def drop_nulls
      wrap_expr(_rbexpr.drop_nulls)
    end

    # Drop floating point NaN values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [8, 9, 10, 11],
    #       "b" => [nil, 4.0, 4.0, Float::NAN]
    #     }
    #   )
    #   df.select(Polars.col("b").drop_nans)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────┐
    #   # │ b    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ 4.0  │
    #   # │ 4.0  │
    #   # └──────┘
    def drop_nans
      wrap_expr(_rbexpr.drop_nans)
    end

    # Get an array with the cumulative sum computed at every element.
    #
    # @param reverse [Boolean]
    #   Reverse the operation.
    #
    # @return [Expr]
    #
    # @note
    #   Dtypes in \\\\{Int8, UInt8, Int16, UInt16} are cast to
    #   Int64 before summing to prevent overflow issues.
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 4]})
    #   df.select(
    #     [
    #       Polars.col("a").cum_sum,
    #       Polars.col("a").cum_sum(reverse: true).alias("a_reverse")
    #     ]
    #   )
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬───────────┐
    #   # │ a   ┆ a_reverse │
    #   # │ --- ┆ ---       │
    #   # │ i64 ┆ i64       │
    #   # ╞═════╪═══════════╡
    #   # │ 1   ┆ 10        │
    #   # │ 3   ┆ 9         │
    #   # │ 6   ┆ 7         │
    #   # │ 10  ┆ 4         │
    #   # └─────┴───────────┘
    def cum_sum(reverse: false)
      wrap_expr(_rbexpr.cum_sum(reverse))
    end

    # Get an array with the cumulative product computed at every element.
    #
    # @param reverse [Boolean]
    #   Reverse the operation.
    #
    # @return [Expr]
    #
    # @note
    #   Dtypes in \\\\{Int8, UInt8, Int16, UInt16} are cast to
    #   Int64 before summing to prevent overflow issues.
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 4]})
    #   df.select(
    #     [
    #       Polars.col("a").cum_prod,
    #       Polars.col("a").cum_prod(reverse: true).alias("a_reverse")
    #     ]
    #   )
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬───────────┐
    #   # │ a   ┆ a_reverse │
    #   # │ --- ┆ ---       │
    #   # │ i64 ┆ i64       │
    #   # ╞═════╪═══════════╡
    #   # │ 1   ┆ 24        │
    #   # │ 2   ┆ 24        │
    #   # │ 6   ┆ 12        │
    #   # │ 24  ┆ 4         │
    #   # └─────┴───────────┘
    def cum_prod(reverse: false)
      wrap_expr(_rbexpr.cum_prod(reverse))
    end

    # Get an array with the cumulative min computed at every element.
    #
    # @param reverse [Boolean]
    #   Reverse the operation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 4]})
    #   df.select(
    #     [
    #       Polars.col("a").cum_min,
    #       Polars.col("a").cum_min(reverse: true).alias("a_reverse")
    #     ]
    #   )
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬───────────┐
    #   # │ a   ┆ a_reverse │
    #   # │ --- ┆ ---       │
    #   # │ i64 ┆ i64       │
    #   # ╞═════╪═══════════╡
    #   # │ 1   ┆ 1         │
    #   # │ 1   ┆ 2         │
    #   # │ 1   ┆ 3         │
    #   # │ 1   ┆ 4         │
    #   # └─────┴───────────┘
    def cum_min(reverse: false)
      wrap_expr(_rbexpr.cum_min(reverse))
    end

    # Get an array with the cumulative max computed at every element.
    #
    # @param reverse [Boolean]
    #   Reverse the operation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 4]})
    #   df.select(
    #     [
    #       Polars.col("a").cum_max,
    #       Polars.col("a").cum_max(reverse: true).alias("a_reverse")
    #     ]
    #   )
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬───────────┐
    #   # │ a   ┆ a_reverse │
    #   # │ --- ┆ ---       │
    #   # │ i64 ┆ i64       │
    #   # ╞═════╪═══════════╡
    #   # │ 1   ┆ 4         │
    #   # │ 2   ┆ 4         │
    #   # │ 3   ┆ 4         │
    #   # │ 4   ┆ 4         │
    #   # └─────┴───────────┘
    def cum_max(reverse: false)
      wrap_expr(_rbexpr.cum_max(reverse))
    end

    # Get an array with the cumulative count computed at every element.
    #
    # Counting from 0 to len
    #
    # @param reverse [Boolean]
    #   Reverse the operation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => ["x", "k", nil, "d"]})
    #   df.with_columns(
    #     [
    #       Polars.col("a").cum_count.alias("cum_count"),
    #       Polars.col("a").cum_count(reverse: true).alias("cum_count_reverse")
    #     ]
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌──────┬───────────┬───────────────────┐
    #   # │ a    ┆ cum_count ┆ cum_count_reverse │
    #   # │ ---  ┆ ---       ┆ ---               │
    #   # │ str  ┆ u32       ┆ u32               │
    #   # ╞══════╪═══════════╪═══════════════════╡
    #   # │ x    ┆ 1         ┆ 3                 │
    #   # │ k    ┆ 2         ┆ 2                 │
    #   # │ null ┆ 2         ┆ 1                 │
    #   # │ d    ┆ 3         ┆ 1                 │
    #   # └──────┴───────────┴───────────────────┘
    def cum_count(reverse: false)
      wrap_expr(_rbexpr.cum_count(reverse))
    end

    # Rounds down to the nearest integer value.
    #
    # Only works on floating point Series.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0.3, 0.5, 1.0, 1.1]})
    #   df.select(Polars.col("a").floor)
    #   # =>
    #   # shape: (4, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 0.0 │
    #   # │ 0.0 │
    #   # │ 1.0 │
    #   # │ 1.0 │
    #   # └─────┘
    def floor
      wrap_expr(_rbexpr.floor)
    end

    # Rounds up to the nearest integer value.
    #
    # Only works on floating point Series.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0.3, 0.5, 1.0, 1.1]})
    #   df.select(Polars.col("a").ceil)
    #   # =>
    #   # shape: (4, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 1.0 │
    #   # │ 1.0 │
    #   # │ 1.0 │
    #   # │ 2.0 │
    #   # └─────┘
    def ceil
      wrap_expr(_rbexpr.ceil)
    end

    # Round underlying floating point data by `decimals` digits.
    #
    # @param decimals [Integer]
    #   Number of decimals to round by.
    # @param mode ['half_to_even', 'half_away_from_zero']
    #   RoundMode.
    #
    #   * *half_to_even*
    #     round to the nearest even number
    #   * *half_away_from_zero*
    #     round to the nearest number away from zero
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0.33, 0.52, 1.02, 1.17]})
    #   df.select(Polars.col("a").round(1))
    #   # =>
    #   # shape: (4, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 0.3 │
    #   # │ 0.5 │
    #   # │ 1.0 │
    #   # │ 1.2 │
    #   # └─────┘
    def round(decimals = 0, mode: "half_to_even")
      wrap_expr(_rbexpr.round(decimals, mode))
    end

    # Round to a number of significant figures.
    #
    # @param digits [Integer]
    #   Number of significant figures to round to.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0.01234, 3.333, 1234.0]})
    #   df.with_columns(Polars.col("a").round_sig_figs(2).alias("round_sig_figs"))
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────────┬────────────────┐
    #   # │ a       ┆ round_sig_figs │
    #   # │ ---     ┆ ---            │
    #   # │ f64     ┆ f64            │
    #   # ╞═════════╪════════════════╡
    #   # │ 0.01234 ┆ 0.012          │
    #   # │ 3.333   ┆ 3.3            │
    #   # │ 1234.0  ┆ 1200.0         │
    #   # └─────────┴────────────────┘
    def round_sig_figs(digits)
      wrap_expr(_rbexpr.round_sig_figs(digits))
    end

    # Truncate numeric data toward zero to `decimals` number of decimal places.
    #
    # @param decimals [Integer]
    #   Number of decimal places to truncate to.
    #
    # @return [Expr]
    #
    # @note
    #   Truncation discards the fractional part beyond the given number of decimals.
    #   For example, when rounding to 0 decimals 0.25, -0.25, 0.99, and -0.99 will
    #   all round to 0. When rounding to 1 decimal 1.9999 rounds to 1.9 and -1.9999
    #   rounds to -1.9. There is no tiebreak behaviour at midpoint values as there
    #   is with :meth:`round` so 0.5 and -0.5 will also round to 0 when decimals=1.
    #
    # @note
    #   This method performs numeric truncation. For truncating temporal
    #   data (dates/datetimes), use :func:`Expr.dt.truncate` instead.
    #
    # @example
    #   df = Polars::DataFrame.new({"n" => [-9.9999, 0.12345, 1.0251, 8.8765]})
    #   df.with_columns(
    #     t0: Polars.col("n").truncate(0),
    #     t1: Polars.col("n").truncate(1),
    #     t2: Polars.col("n").truncate(2),
    #     t3: Polars.col("n").truncate(3),
    #     t4: Polars.col("n").truncate(4)
    #   )
    #   # =>
    #   # shape: (4, 6)
    #   # ┌─────────┬──────┬──────┬───────┬────────┬─────────┐
    #   # │ n       ┆ t0   ┆ t1   ┆ t2    ┆ t3     ┆ t4      │
    #   # │ ---     ┆ ---  ┆ ---  ┆ ---   ┆ ---    ┆ ---     │
    #   # │ f64     ┆ f64  ┆ f64  ┆ f64   ┆ f64    ┆ f64     │
    #   # ╞═════════╪══════╪══════╪═══════╪════════╪═════════╡
    #   # │ -9.9999 ┆ -9.0 ┆ -9.9 ┆ -9.99 ┆ -9.999 ┆ -9.9999 │
    #   # │ 0.12345 ┆ 0.0  ┆ 0.1  ┆ 0.12  ┆ 0.123  ┆ 0.1234  │
    #   # │ 1.0251  ┆ 1.0  ┆ 1.0  ┆ 1.02  ┆ 1.025  ┆ 1.025   │
    #   # │ 8.8765  ┆ 8.0  ┆ 8.8  ┆ 8.87  ┆ 8.876  ┆ 8.8765  │
    #   # └─────────┴──────┴──────┴───────┴────────┴─────────┘
    def truncate(decimals = 0)
      Utils.wrap_expr(_rbexpr.truncate(decimals))
    end

    # Compute the dot/inner product between two Expressions.
    #
    # @param other [Expr]
    #   Expression to compute dot product with.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 3, 5],
    #       "b" => [2, 4, 6]
    #     }
    #   )
    #   df.select(Polars.col("a").dot(Polars.col("b")))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 44  │
    #   # └─────┘
    def dot(other)
      other = Utils.parse_into_expression(other, str_as_lit: false)
      wrap_expr(_rbexpr.dot(other))
    end

    # Compute the most occurring value(s).
    #
    # Can return multiple Values.
    #
    # @param maintain_order [Boolean]
    #   Maintain order of data. This requires more work.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 1, 2, 3],
    #       "b" => [1, 1, 2, 2]
    #     }
    #   )
    #   df.select(Polars.all.mode.first)
    #   # =>
    #   # shape: (2, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ i64 ┆ i64 │
    #   # ╞═════╪═════╡
    #   # │ 1   ┆ 1   │
    #   # │ 1   ┆ 2   │
    #   # └─────┴─────┘
    def mode(maintain_order: false)
      wrap_expr(_rbexpr.mode(maintain_order))
    end

    # Cast between data types.
    #
    # @param dtype [Object]
    #   DataType to cast to.
    # @param strict [Boolean]
    #   Throw an error if a cast could not be done.
    #   For instance, due to an overflow.
    # @param wrap_numerical [Boolean]
    #   If true numeric casts wrap overflowing values instead of
    #   marking the cast as invalid.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, 3],
    #       "b" => ["4", "5", "6"]
    #     }
    #   )
    #   df.with_columns(
    #     [
    #       Polars.col("a").cast(Polars::Float64),
    #       Polars.col("b").cast(Polars::Int32)
    #     ]
    #   )
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ f64 ┆ i32 │
    #   # ╞═════╪═════╡
    #   # │ 1.0 ┆ 4   │
    #   # │ 2.0 ┆ 5   │
    #   # │ 3.0 ┆ 6   │
    #   # └─────┴─────┘
    def cast(dtype, strict: true, wrap_numerical: false)
      dtype = Utils.parse_into_datatype_expr(dtype)
      wrap_expr(_rbexpr.cast(dtype._rbdatatype_expr, strict, wrap_numerical))
    end

    # Sort this column. In projection/ selection context the whole column is sorted.
    #
    # If used in a group by context, the groups are sorted.
    #
    # @param descending [Boolean]
    #   false -> order from small to large.
    #   true -> order from large to small.
    # @param nulls_last [Boolean]
    #   If true nulls are considered to be larger than any valid value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "group" => [
    #         "one",
    #         "one",
    #         "one",
    #         "two",
    #         "two",
    #         "two"
    #       ],
    #       "value" => [1, 98, 2, 3, 99, 4]
    #     }
    #   )
    #   df.select(Polars.col("value").sort)
    #   # =>
    #   # shape: (6, 1)
    #   # ┌───────┐
    #   # │ value │
    #   # │ ---   │
    #   # │ i64   │
    #   # ╞═══════╡
    #   # │ 1     │
    #   # │ 2     │
    #   # │ 3     │
    #   # │ 4     │
    #   # │ 98    │
    #   # │ 99    │
    #   # └───────┘
    #
    # @example
    #   df.select(Polars.col("value").sort)
    #   # =>
    #   # shape: (6, 1)
    #   # ┌───────┐
    #   # │ value │
    #   # │ ---   │
    #   # │ i64   │
    #   # ╞═══════╡
    #   # │ 1     │
    #   # │ 2     │
    #   # │ 3     │
    #   # │ 4     │
    #   # │ 98    │
    #   # │ 99    │
    #   # └───────┘
    #
    # @example
    #   df.group_by("group").agg(Polars.col("value").sort)
    #   # =>
    #   # shape: (2, 2)
    #   # ┌───────┬────────────┐
    #   # │ group ┆ value      │
    #   # │ ---   ┆ ---        │
    #   # │ str   ┆ list[i64]  │
    #   # ╞═══════╪════════════╡
    #   # │ two   ┆ [3, 4, 99] │
    #   # │ one   ┆ [1, 2, 98] │
    #   # └───────┴────────────┘
    def sort(descending: false, nulls_last: false)
      wrap_expr(_rbexpr.sort_with(descending, nulls_last))
    end

    # Return the `k` largest elements.
    #
    # If 'reverse: true` the smallest elements will be given.
    #
    # @param k [Integer]
    #   Number of elements to return.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "value" => [1, 98, 2, 3, 99, 4]
    #     }
    #   )
    #   df.select(
    #     [
    #       Polars.col("value").top_k.alias("top_k"),
    #       Polars.col("value").bottom_k.alias("bottom_k")
    #     ]
    #   )
    #   # =>
    #   # shape: (5, 2)
    #   # ┌───────┬──────────┐
    #   # │ top_k ┆ bottom_k │
    #   # │ ---   ┆ ---      │
    #   # │ i64   ┆ i64      │
    #   # ╞═══════╪══════════╡
    #   # │ 99    ┆ 1        │
    #   # │ 98    ┆ 2        │
    #   # │ 4     ┆ 3        │
    #   # │ 3     ┆ 4        │
    #   # │ 2     ┆ 98       │
    #   # └───────┴──────────┘
    def top_k(k: 5)
      k = Utils.parse_into_expression(k)
      wrap_expr(_rbexpr.top_k(k))
    end

    # Return the elements corresponding to the `k` largest elements of the `by` column(s).
    #
    # Non-null elements are always preferred over null elements, regardless of
    # the value of `reverse`. The output is not guaranteed to be in any
    # particular order, call :func:`sort` after this function if you wish the
    # output to be sorted.
    #
    # @param by [Object]
    #   Column(s) used to determine the largest elements.
    #   Accepts expression input. Strings are parsed as column names.
    # @param k [Integer]
    #   Number of elements to return.
    # @param reverse [Object]
    #   Consider the `k` smallest elements of the `by` column(s) (instead of the `k`
    #   largest). This can be specified per column by passing an array of
    #   booleans.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, 3, 4, 5, 6],
    #       "b" => [6, 5, 4, 3, 2, 1],
    #       "c" => ["Apple", "Orange", "Apple", "Apple", "Banana", "Banana"]
    #     }
    #   )
    #   # =>
    #   # shape: (6, 3)
    #   # ┌─────┬─────┬────────┐
    #   # │ a   ┆ b   ┆ c      │
    #   # │ --- ┆ --- ┆ ---    │
    #   # │ i64 ┆ i64 ┆ str    │
    #   # ╞═════╪═════╪════════╡
    #   # │ 1   ┆ 6   ┆ Apple  │
    #   # │ 2   ┆ 5   ┆ Orange │
    #   # │ 3   ┆ 4   ┆ Apple  │
    #   # │ 4   ┆ 3   ┆ Apple  │
    #   # │ 5   ┆ 2   ┆ Banana │
    #   # │ 6   ┆ 1   ┆ Banana │
    #   # └─────┴─────┴────────┘
    #
    # @example Get the top 2 rows by column `a` or `b`.
    #   df.select(
    #     Polars.all.top_k_by("a", k: 2).name.suffix("_top_by_a"),
    #     Polars.all.top_k_by("b", k: 2).name.suffix("_top_by_b")
    #   )
    #   # =>
    #   # shape: (2, 6)
    #   # ┌────────────┬────────────┬────────────┬────────────┬────────────┬────────────┐
    #   # │ a_top_by_a ┆ b_top_by_a ┆ c_top_by_a ┆ a_top_by_b ┆ b_top_by_b ┆ c_top_by_b │
    #   # │ ---        ┆ ---        ┆ ---        ┆ ---        ┆ ---        ┆ ---        │
    #   # │ i64        ┆ i64        ┆ str        ┆ i64        ┆ i64        ┆ str        │
    #   # ╞════════════╪════════════╪════════════╪════════════╪════════════╪════════════╡
    #   # │ 6          ┆ 1          ┆ Banana     ┆ 1          ┆ 6          ┆ Apple      │
    #   # │ 5          ┆ 2          ┆ Banana     ┆ 2          ┆ 5          ┆ Orange     │
    #   # └────────────┴────────────┴────────────┴────────────┴────────────┴────────────┘
    #
    # @example Get the top 2 rows by multiple columns with given order.
    #   df.select(
    #     Polars.all
    #     .top_k_by(["c", "a"], k: 2, reverse: [false, true])
    #     .name.suffix("_by_ca"),
    #     Polars.all
    #     .top_k_by(["c", "b"], k: 2, reverse: [false, true])
    #     .name.suffix("_by_cb")
    #   )
    #   # =>
    #   # shape: (2, 6)
    #   # ┌─────────┬─────────┬─────────┬─────────┬─────────┬─────────┐
    #   # │ a_by_ca ┆ b_by_ca ┆ c_by_ca ┆ a_by_cb ┆ b_by_cb ┆ c_by_cb │
    #   # │ ---     ┆ ---     ┆ ---     ┆ ---     ┆ ---     ┆ ---     │
    #   # │ i64     ┆ i64     ┆ str     ┆ i64     ┆ i64     ┆ str     │
    #   # ╞═════════╪═════════╪═════════╪═════════╪═════════╪═════════╡
    #   # │ 2       ┆ 5       ┆ Orange  ┆ 2       ┆ 5       ┆ Orange  │
    #   # │ 5       ┆ 2       ┆ Banana  ┆ 6       ┆ 1       ┆ Banana  │
    #   # └─────────┴─────────┴─────────┴─────────┴─────────┴─────────┘
    #
    # @example Get the top 2 rows by column `a` in each group.
    #   df.group_by("c", maintain_order: true)
    #     .agg(Polars.all.top_k_by("a", k: 2))
    #     .explode(Polars.all.exclude("c"), empty_as_null: false)
    #   # =>
    #   # shape: (5, 3)
    #   # ┌────────┬─────┬─────┐
    #   # │ c      ┆ a   ┆ b   │
    #   # │ ---    ┆ --- ┆ --- │
    #   # │ str    ┆ i64 ┆ i64 │
    #   # ╞════════╪═════╪═════╡
    #   # │ Apple  ┆ 4   ┆ 3   │
    #   # │ Apple  ┆ 3   ┆ 4   │
    #   # │ Orange ┆ 2   ┆ 5   │
    #   # │ Banana ┆ 6   ┆ 1   │
    #   # │ Banana ┆ 5   ┆ 2   │
    #   # └────────┴─────┴─────┘
    def top_k_by(
      by,
      k: 5,
      reverse: false
    )
      k = Utils.parse_into_expression(k)
      by = Utils.parse_into_list_of_expressions(by)
      reverse = Utils.extend_bool(reverse, by.length, "reverse", "by")
      wrap_expr(_rbexpr.top_k_by(by, k, reverse))
    end

    # Return the `k` smallest elements.
    #
    # If 'reverse: true` the smallest elements will be given.
    #
    # @param k [Integer]
    #   Number of elements to return.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "value" => [1, 98, 2, 3, 99, 4]
    #     }
    #   )
    #   df.select(
    #     [
    #       Polars.col("value").top_k.alias("top_k"),
    #       Polars.col("value").bottom_k.alias("bottom_k")
    #     ]
    #   )
    #   # =>
    #   # shape: (5, 2)
    #   # ┌───────┬──────────┐
    #   # │ top_k ┆ bottom_k │
    #   # │ ---   ┆ ---      │
    #   # │ i64   ┆ i64      │
    #   # ╞═══════╪══════════╡
    #   # │ 99    ┆ 1        │
    #   # │ 98    ┆ 2        │
    #   # │ 4     ┆ 3        │
    #   # │ 3     ┆ 4        │
    #   # │ 2     ┆ 98       │
    #   # └───────┴──────────┘
    def bottom_k(k: 5)
      k = Utils.parse_into_expression(k)
      wrap_expr(_rbexpr.bottom_k(k))
    end

    # Return the elements corresponding to the `k` smallest elements of the `by` column(s).
    #
    # Non-null elements are always preferred over null elements, regardless of
    # the value of `reverse`. The output is not guaranteed to be in any
    # particular order, call :func:`sort` after this function if you wish the
    # output to be sorted.
    #
    # @param by [Object]
    #   Column(s) used to determine the smallest elements.
    #   Accepts expression input. Strings are parsed as column names.
    # @param k [Integer]
    #   Number of elements to return.
    # @param reverse [Object]
    #   Consider the `k` largest elements of the `by` column(s) (instead of the `k`
    #   smallest). This can be specified per column by passing an array of
    #   booleans.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, 3, 4, 5, 6],
    #       "b" => [6, 5, 4, 3, 2, 1],
    #       "c" => ["Apple", "Orange", "Apple", "Apple", "Banana", "Banana"],
    #     }
    #   )
    #   # =>
    #   # shape: (6, 3)
    #   # ┌─────┬─────┬────────┐
    #   # │ a   ┆ b   ┆ c      │
    #   # │ --- ┆ --- ┆ ---    │
    #   # │ i64 ┆ i64 ┆ str    │
    #   # ╞═════╪═════╪════════╡
    #   # │ 1   ┆ 6   ┆ Apple  │
    #   # │ 2   ┆ 5   ┆ Orange │
    #   # │ 3   ┆ 4   ┆ Apple  │
    #   # │ 4   ┆ 3   ┆ Apple  │
    #   # │ 5   ┆ 2   ┆ Banana │
    #   # │ 6   ┆ 1   ┆ Banana │
    #   # └─────┴─────┴────────┘
    #
    # @example Get the bottom 2 rows by column `a` or `b`.
    #   df.select(
    #     Polars.all.bottom_k_by("a", k: 2).name.suffix("_btm_by_a"),
    #     Polars.all.bottom_k_by("b", k: 2).name.suffix("_btm_by_b")
    #   )
    #   # =>
    #   # shape: (2, 6)
    #   # ┌────────────┬────────────┬────────────┬────────────┬────────────┬────────────┐
    #   # │ a_btm_by_a ┆ b_btm_by_a ┆ c_btm_by_a ┆ a_btm_by_b ┆ b_btm_by_b ┆ c_btm_by_b │
    #   # │ ---        ┆ ---        ┆ ---        ┆ ---        ┆ ---        ┆ ---        │
    #   # │ i64        ┆ i64        ┆ str        ┆ i64        ┆ i64        ┆ str        │
    #   # ╞════════════╪════════════╪════════════╪════════════╪════════════╪════════════╡
    #   # │ 1          ┆ 6          ┆ Apple      ┆ 6          ┆ 1          ┆ Banana     │
    #   # │ 2          ┆ 5          ┆ Orange     ┆ 5          ┆ 2          ┆ Banana     │
    #   # └────────────┴────────────┴────────────┴────────────┴────────────┴────────────┘
    #
    # @example Get the bottom 2 rows by multiple columns with given order.
    #   df.select(
    #     Polars.all
    #     .bottom_k_by(["c", "a"], k: 2, reverse: [false, true])
    #     .name.suffix("_by_ca"),
    #     Polars.all
    #     .bottom_k_by(["c", "b"], k: 2, reverse: [false, true])
    #     .name.suffix("_by_cb"),
    #   )
    #   # =>
    #   # shape: (2, 6)
    #   # ┌─────────┬─────────┬─────────┬─────────┬─────────┬─────────┐
    #   # │ a_by_ca ┆ b_by_ca ┆ c_by_ca ┆ a_by_cb ┆ b_by_cb ┆ c_by_cb │
    #   # │ ---     ┆ ---     ┆ ---     ┆ ---     ┆ ---     ┆ ---     │
    #   # │ i64     ┆ i64     ┆ str     ┆ i64     ┆ i64     ┆ str     │
    #   # ╞═════════╪═════════╪═════════╪═════════╪═════════╪═════════╡
    #   # │ 4       ┆ 3       ┆ Apple   ┆ 1       ┆ 6       ┆ Apple   │
    #   # │ 3       ┆ 4       ┆ Apple   ┆ 3       ┆ 4       ┆ Apple   │
    #   # └─────────┴─────────┴─────────┴─────────┴─────────┴─────────┘
    #
    # @example Get the bottom 2 rows by column `a` in each group.
    #   df.group_by("c", maintain_order: true)
    #     .agg(Polars.all.bottom_k_by("a", k: 2))
    #     .explode(Polars.all.exclude("c"), empty_as_null: false)
    #   # =>
    #   # shape: (5, 3)
    #   # ┌────────┬─────┬─────┐
    #   # │ c      ┆ a   ┆ b   │
    #   # │ ---    ┆ --- ┆ --- │
    #   # │ str    ┆ i64 ┆ i64 │
    #   # ╞════════╪═════╪═════╡
    #   # │ Apple  ┆ 1   ┆ 6   │
    #   # │ Apple  ┆ 3   ┆ 4   │
    #   # │ Orange ┆ 2   ┆ 5   │
    #   # │ Banana ┆ 5   ┆ 2   │
    #   # │ Banana ┆ 6   ┆ 1   │
    #   # └────────┴─────┴─────┘
    def bottom_k_by(
      by,
      k: 5,
      reverse: false
    )
      k = Utils.parse_into_expression(k)
      by = Utils.parse_into_list_of_expressions(by)
      reverse = Utils.extend_bool(reverse, by.length, "reverse", "by")
      wrap_expr(_rbexpr.bottom_k_by(by, k, reverse))
    end

    # Get the index values that would sort this column.
    #
    # @param descending [Boolean]
    #   Sort in reverse (descending) order.
    # @param nulls_last [Boolean]
    #   Place null values last instead of first.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [20, 10, 30]
    #     }
    #   )
    #   df.select(Polars.col("a").arg_sort)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # │ 0   │
    #   # │ 2   │
    #   # └─────┘
    def arg_sort(descending: false, nulls_last: false)
      wrap_expr(_rbexpr.arg_sort(descending, nulls_last))
    end

    # Get the index of the maximal value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [20, 10, 30]
    #     }
    #   )
    #   df.select(Polars.col("a").arg_max)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 2   │
    #   # └─────┘
    def arg_max
      wrap_expr(_rbexpr.arg_max)
    end

    # Get the index of the minimal value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [20, 10, 30]
    #     }
    #   )
    #   df.select(Polars.col("a").arg_min)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # └─────┘
    def arg_min
      wrap_expr(_rbexpr.arg_min)
    end

    # Get the index of the first occurrence of a value, or `nil` if it's not found.
    #
    # @param element [Object]
    #   Value to find.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, nil, 17]})
    #   df.select(
    #     [
    #       Polars.col("a").index_of(17).alias("seventeen"),
    #       Polars.col("a").index_of(nil).alias("null"),
    #       Polars.col("a").index_of(55).alias("fiftyfive")
    #     ]
    #   )
    #   # =>
    #   # shape: (1, 3)
    #   # ┌───────────┬──────┬───────────┐
    #   # │ seventeen ┆ null ┆ fiftyfive │
    #   # │ ---       ┆ ---  ┆ ---       │
    #   # │ u32       ┆ u32  ┆ u32       │
    #   # ╞═══════════╪══════╪═══════════╡
    #   # │ 2         ┆ 1    ┆ null      │
    #   # └───────────┴──────┴───────────┘
    def index_of(element)
      element = Utils.parse_into_expression(element, str_as_lit: true)
      wrap_expr(_rbexpr.index_of(element))
    end

    # Find indices where elements should be inserted to maintain order.
    #
    # @param element [Object]
    #   Expression or scalar value.
    # @param side ['any', 'left', 'right']
    #   If 'any', the index of the first suitable location found is given.
    #   If 'left', the index of the leftmost suitable location found is given.
    #   If 'right', return the rightmost suitable location found is given.
    # @param descending [Boolean]
    #   Boolean indicating whether the values are descending or not (they
    #   are required to be sorted either way).
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "values" => [1, 2, 3, 5]
    #     }
    #   )
    #   df.select(
    #     [
    #       Polars.col("values").search_sorted(0).alias("zero"),
    #       Polars.col("values").search_sorted(3).alias("three"),
    #       Polars.col("values").search_sorted(6).alias("six")
    #     ]
    #   )
    #   # =>
    #   # shape: (1, 3)
    #   # ┌──────┬───────┬─────┐
    #   # │ zero ┆ three ┆ six │
    #   # │ ---  ┆ ---   ┆ --- │
    #   # │ u32  ┆ u32   ┆ u32 │
    #   # ╞══════╪═══════╪═════╡
    #   # │ 0    ┆ 2     ┆ 4   │
    #   # └──────┴───────┴─────┘
    def search_sorted(element, side: "any", descending: false)
      element = Utils.parse_into_expression(element, str_as_lit: false)
      wrap_expr(_rbexpr.search_sorted(element, side, descending))
    end

    # Sort this column by the ordering of another column, or multiple other columns.
    #
    # In projection/ selection context the whole column is sorted.
    # If used in a group by context, the groups are sorted.
    #
    # @param by [Object]
    #   The column(s) used for sorting.
    # @param more_by [Array]
    #   Additional columns to sort by, specified as positional arguments.
    # @param descending [Boolean]
    #   false -> order from small to large.
    #   true -> order from large to small.
    # @param nulls_last [Boolean]
    #   Place null values last; can specify a single boolean applying to all columns
    #   or an array of booleans for per-column control.
    # @param multithreaded [Boolean]
    #   Sort using multiple threads.
    # @param maintain_order [Boolean]
    #   Whether the order should be maintained if elements are equal.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "group" => [
    #         "one",
    #         "one",
    #         "one",
    #         "two",
    #         "two",
    #         "two"
    #       ],
    #       "value" => [1, 98, 2, 3, 99, 4]
    #     }
    #   )
    #   df.select(Polars.col("group").sort_by("value"))
    #   # =>
    #   # shape: (6, 1)
    #   # ┌───────┐
    #   # │ group │
    #   # │ ---   │
    #   # │ str   │
    #   # ╞═══════╡
    #   # │ one   │
    #   # │ one   │
    #   # │ two   │
    #   # │ two   │
    #   # │ one   │
    #   # │ two   │
    #   # └───────┘
    def sort_by(by, *more_by, descending: false, nulls_last: false, multithreaded: true, maintain_order: false)
      by = Utils.parse_into_list_of_expressions(by, *more_by)
      descending = Utils.extend_bool(descending, by.length, "descending", "by")
      nulls_last = Utils.extend_bool(nulls_last, by.length, "nulls_last", "by")
      wrap_expr(
        _rbexpr.sort_by(
          by, descending, nulls_last, multithreaded, maintain_order
        )
      )
    end

    # Take values by index.
    #
    # @param indices [Expr]
    #   An expression that leads to a `:u32` dtyped Series.
    # @param null_on_oob [Boolean]
    #   Behavior if an index is out of bounds:
    #
    #   - true  -> set the result to null
    #   - false -> raise an error
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "group" => [
    #         "one",
    #         "one",
    #         "one",
    #         "two",
    #         "two",
    #         "two"
    #       ],
    #       "value" => [1, 98, 2, 3, 99, 4]
    #     }
    #   )
    #   df.group_by("group", maintain_order: true).agg(Polars.col("value").gather([2, 1]))
    #   # =>
    #   # shape: (2, 2)
    #   # ┌───────┬───────────┐
    #   # │ group ┆ value     │
    #   # │ ---   ┆ ---       │
    #   # │ str   ┆ list[i64] │
    #   # ╞═══════╪═══════════╡
    #   # │ one   ┆ [2, 98]   │
    #   # │ two   ┆ [4, 99]   │
    #   # └───────┴───────────┘
    def gather(indices, null_on_oob: false)
      if indices.is_a?(::Array)
        indices_lit_rbexpr = Polars.lit(Series.new("", indices, dtype: Int64))._rbexpr
      else
        indices_lit_rbexpr = Utils.parse_into_expression(indices)
      end
      wrap_expr(_rbexpr.gather(indices_lit_rbexpr, null_on_oob))
    end

    # Return a single value by index.
    #
    # @param index [Object]
    #   An expression that leads to a UInt32 index.
    # @param null_on_oob [Boolean]
    #   Behavior if an index is out of bounds:
    #
    #   - true  -> set the result to null
    #   - false -> raise an error
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "group" => [
    #         "one",
    #         "one",
    #         "one",
    #         "two",
    #         "two",
    #         "two"
    #       ],
    #       "value" => [1, 98, 2, 3, 99, 4]
    #     }
    #   )
    #   df.group_by("group", maintain_order: true).agg(Polars.col("value").get(1))
    #   # =>
    #   # shape: (2, 2)
    #   # ┌───────┬───────┐
    #   # │ group ┆ value │
    #   # │ ---   ┆ ---   │
    #   # │ str   ┆ i64   │
    #   # ╞═══════╪═══════╡
    #   # │ one   ┆ 98    │
    #   # │ two   ┆ 99    │
    #   # └───────┴───────┘
    def get(index, null_on_oob: false)
      index_lit = Utils.parse_into_expression(index)
      wrap_expr(_rbexpr.get(index_lit, null_on_oob))
    end

    # Shift the values by a given period.
    #
    # @param n [Integer]
    #   Number of places to shift (may be negative).
    # @param fill_value [Object]
    #   Fill the resulting null values with this value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"foo" => [1, 2, 3, 4]})
    #   df.select(Polars.col("foo").shift(1))
    #   # =>
    #   # shape: (4, 1)
    #   # ┌──────┐
    #   # │ foo  │
    #   # │ ---  │
    #   # │ i64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ 1    │
    #   # │ 2    │
    #   # │ 3    │
    #   # └──────┘
    def shift(n = 1, fill_value: nil)
      if !fill_value.nil?
        fill_value = Utils.parse_into_expression(fill_value, str_as_lit: true)
      end
      n = Utils.parse_into_expression(n)
      wrap_expr(_rbexpr.shift(n, fill_value))
    end

    # Fill null values using the specified value or strategy.
    #
    # To interpolate over null values see interpolate.
    #
    # @param value [Object]
    #   Value used to fill null values.
    # @param strategy [nil, "forward", "backward", "min", "max", "mean", "zero", "one"]
    #   Strategy used to fill null values.
    # @param limit [Integer]
    #   Number of consecutive null values to fill when using the 'forward' or
    #   'backward' strategy.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, nil],
    #       "b" => [4, nil, 6]
    #     }
    #   )
    #   df.fill_null(strategy: "zero")
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ i64 ┆ i64 │
    #   # ╞═════╪═════╡
    #   # │ 1   ┆ 4   │
    #   # │ 2   ┆ 0   │
    #   # │ 0   ┆ 6   │
    #   # └─────┴─────┘
    #
    # @example
    #   df.fill_null(99)
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ i64 ┆ i64 │
    #   # ╞═════╪═════╡
    #   # │ 1   ┆ 4   │
    #   # │ 2   ┆ 99  │
    #   # │ 99  ┆ 6   │
    #   # └─────┴─────┘
    #
    # @example
    #   df.fill_null(strategy: "forward")
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ i64 ┆ i64 │
    #   # ╞═════╪═════╡
    #   # │ 1   ┆ 4   │
    #   # │ 2   ┆ 4   │
    #   # │ 2   ┆ 6   │
    #   # └─────┴─────┘
    def fill_null(value = nil, strategy: nil, limit: nil)
      if !value.nil? && !strategy.nil?
        raise ArgumentError, "cannot specify both 'value' and 'strategy'."
      elsif value.nil? && strategy.nil?
        raise ArgumentError, "must specify either a fill 'value' or 'strategy'"
      elsif ["forward", "backward"].include?(strategy) && !limit.nil?
        raise ArgumentError, "can only specify 'limit' when strategy is set to 'backward' or 'forward'"
      end

      if !value.nil?
        value = Utils.parse_into_expression(value, str_as_lit: true)
        wrap_expr(_rbexpr.fill_null(value))
      else
        wrap_expr(_rbexpr.fill_null_with_strategy(strategy, limit))
      end
    end

    # Fill floating point NaN value with a fill value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1.0, nil, Float::NAN],
    #       "b" => [4.0, Float::NAN, 6]
    #     }
    #   )
    #   df.fill_nan("zero")
    #   # =>
    #   # shape: (3, 2)
    #   # ┌──────┬──────┐
    #   # │ a    ┆ b    │
    #   # │ ---  ┆ ---  │
    #   # │ str  ┆ str  │
    #   # ╞══════╪══════╡
    #   # │ 1.0  ┆ 4.0  │
    #   # │ null ┆ zero │
    #   # │ zero ┆ 6.0  │
    #   # └──────┴──────┘
    def fill_nan(value)
      fill_value_rbexpr = Utils.parse_into_expression(value, str_as_lit: true)
      wrap_expr(_rbexpr.fill_nan(fill_value_rbexpr))
    end

    # Fill missing values with the latest seen values.
    #
    # @param limit [Integer]
    #   The number of consecutive null values to forward fill.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, nil],
    #       "b" => [4, nil, 6]
    #     }
    #   )
    #   df.select(Polars.all.forward_fill)
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ i64 ┆ i64 │
    #   # ╞═════╪═════╡
    #   # │ 1   ┆ 4   │
    #   # │ 2   ┆ 4   │
    #   # │ 2   ┆ 6   │
    #   # └─────┴─────┘
    def forward_fill(limit: nil)
      fill_null(strategy: "forward", limit: limit)
    end

    # Fill missing values with the next to be seen values.
    #
    # @param limit [Integer]
    #   The number of consecutive null values to backward fill.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, nil],
    #       "b" => [4, nil, 6]
    #     }
    #   )
    #   df.select(Polars.all.backward_fill)
    #   # =>
    #   # shape: (3, 2)
    #   # ┌──────┬─────┐
    #   # │ a    ┆ b   │
    #   # │ ---  ┆ --- │
    #   # │ i64  ┆ i64 │
    #   # ╞══════╪═════╡
    #   # │ 1    ┆ 4   │
    #   # │ 2    ┆ 6   │
    #   # │ null ┆ 6   │
    #   # └──────┴─────┘
    def backward_fill(limit: nil)
      fill_null(strategy: "backward", limit: limit)
    end

    # Reverse the selection.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "A" => [1, 2, 3, 4, 5],
    #       "fruits" => ["banana", "banana", "apple", "apple", "banana"],
    #       "B" => [5, 4, 3, 2, 1],
    #       "cars" => ["beetle", "audi", "beetle", "beetle", "beetle"]
    #     }
    #   )
    #   df.select(
    #     [
    #       Polars.all,
    #       Polars.all.reverse.name.suffix("_reverse")
    #     ]
    #   )
    #   # =>
    #   # shape: (5, 8)
    #   # ┌─────┬────────┬─────┬────────┬───────────┬────────────────┬───────────┬──────────────┐
    #   # │ A   ┆ fruits ┆ B   ┆ cars   ┆ A_reverse ┆ fruits_reverse ┆ B_reverse ┆ cars_reverse │
    #   # │ --- ┆ ---    ┆ --- ┆ ---    ┆ ---       ┆ ---            ┆ ---       ┆ ---          │
    #   # │ i64 ┆ str    ┆ i64 ┆ str    ┆ i64       ┆ str            ┆ i64       ┆ str          │
    #   # ╞═════╪════════╪═════╪════════╪═══════════╪════════════════╪═══════════╪══════════════╡
    #   # │ 1   ┆ banana ┆ 5   ┆ beetle ┆ 5         ┆ banana         ┆ 1         ┆ beetle       │
    #   # │ 2   ┆ banana ┆ 4   ┆ audi   ┆ 4         ┆ apple          ┆ 2         ┆ beetle       │
    #   # │ 3   ┆ apple  ┆ 3   ┆ beetle ┆ 3         ┆ apple          ┆ 3         ┆ beetle       │
    #   # │ 4   ┆ apple  ┆ 2   ┆ beetle ┆ 2         ┆ banana         ┆ 4         ┆ audi         │
    #   # │ 5   ┆ banana ┆ 1   ┆ beetle ┆ 1         ┆ banana         ┆ 5         ┆ beetle       │
    #   # └─────┴────────┴─────┴────────┴───────────┴────────────────┴───────────┴──────────────┘
    def reverse
      wrap_expr(_rbexpr.reverse)
    end

    # Get standard deviation.
    #
    # @param ddof [Integer]
    #   Degrees of freedom.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1, 0, 1]})
    #   df.select(Polars.col("a").std)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 1.0 │
    #   # └─────┘
    def std(ddof: 1)
      wrap_expr(_rbexpr.std(ddof))
    end

    # Get variance.
    #
    # @param ddof [Integer]
    #   Degrees of freedom.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1, 0, 1]})
    #   df.select(Polars.col("a").var)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 1.0 │
    #   # └─────┘
    def var(ddof: 1)
      wrap_expr(_rbexpr.var(ddof))
    end

    # Get maximum value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1.0, Float::NAN, 1.0]})
    #   df.select(Polars.col("a").max)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 1.0 │
    #   # └─────┘
    def max
      wrap_expr(_rbexpr.max)
    end

    # Get maximum value, ordered by another expression.
    #
    # If the by expression has multiple values equal to the maximum it is not
    # defined which value will be chosen.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # @param by [Object]
    #   Column used to determine the largest element.
    #   Accepts expression input. Strings are parsed as column names.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1.0, Float::NAN, 1.0], "b" => ["x", "y", "z"]})
    #   df.select(Polars.col("b").max_by("a"))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ b   │
    #   # │ --- │
    #   # │ str │
    #   # ╞═════╡
    #   # │ z   │
    #   # └─────┘
    def max_by(by)
      by_rbexpr = Utils.parse_into_expression(by)
      wrap_expr(_rbexpr.max_by(by_rbexpr))
    end

    # Get minimum value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1.0, Float::NAN, 1.0]})
    #   df.select(Polars.col("a").min)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ -1.0 │
    #   # └──────┘
    def min
      wrap_expr(_rbexpr.min)
    end

    # Get minimum value, ordered by another expression.
    #
    # If the by expression has multiple values equal to the minimum it is not
    # defined which value will be chosen.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # @param by [Object]
    #   Column used to determine the smallest element.
    #   Accepts expression input. Strings are parsed as column names.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1.0, Float::NAN, 1.0], "b" => ["x", "y", "z"]})
    #   df.select(Polars.col("b").min_by("a"))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ b   │
    #   # │ --- │
    #   # │ str │
    #   # ╞═════╡
    #   # │ x   │
    #   # └─────┘
    def min_by(by)
      by_rbexpr = Utils.parse_into_expression(by)
      wrap_expr(_rbexpr.min_by(by_rbexpr))
    end

    # Get maximum value, but propagate/poison encountered NaN values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0.0, Float::NAN]})
    #   df.select(Polars.col("a").nan_max)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ NaN │
    #   # └─────┘
    def nan_max
      wrap_expr(_rbexpr.nan_max)
    end

    # Get minimum value, but propagate/poison encountered NaN values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0.0, Float::NAN]})
    #   df.select(Polars.col("a").nan_min)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ NaN │
    #   # └─────┘
    def nan_min
      wrap_expr(_rbexpr.nan_min)
    end

    # Get sum value.
    #
    # @return [Expr]
    #
    # @note
    #   Dtypes in \\\\{Int8, UInt8, Int16, UInt16} are cast to
    #   Int64 before summing to prevent overflow issues.
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1, 0, 1]})
    #   df.select(Polars.col("a").sum)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 0   │
    #   # └─────┘
    def sum
      wrap_expr(_rbexpr.sum)
    end

    # Get mean value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1, 0, 1]})
    #   df.select(Polars.col("a").mean)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 0.0 │
    #   # └─────┘
    def mean
      wrap_expr(_rbexpr.mean)
    end

    # Get median value using linear interpolation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1, 0, 1]})
    #   df.select(Polars.col("a").median)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 0.0 │
    #   # └─────┘
    def median
      wrap_expr(_rbexpr.median)
    end

    # Compute the product of an expression.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").product)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 6   │
    #   # └─────┘
    def product
      wrap_expr(_rbexpr.product)
    end

    # Count unique values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 1, 2]})
    #   df.select(Polars.col("a").n_unique)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 2   │
    #   # └─────┘
    def n_unique
      wrap_expr(_rbexpr.n_unique)
    end

    # Approx count unique values.
    #
    # This is done using the HyperLogLog++ algorithm for cardinality estimation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 1, 2]})
    #   df.select(Polars.col("a").approx_n_unique)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 2   │
    #   # └─────┘
    def approx_n_unique
      wrap_expr(_rbexpr.approx_n_unique)
    end

    # Compute approximate quantile(s) of an expression.
    #
    # @param quantile [Object]
    #   A single quantile, a list of quantiles, or an expression that
    #   resolves to a list of quantiles. The dtype of the expression must
    #   be a floating point value.
    # @param method [String]
    #   Specifies which approximate-quantile algorithm is to be used.
    #   When set to 'auto', polars will use KLL if the quantiles are all
    #   in `[0.05, 0.95]` or one of the REQ variants if any of the quantiles
    #   falls outside of the middle range.
    #
    #   When set to `'kll'`, Polars will use the KLL method. This is generally
    #   the most efficient algorithm. In this case, the `error` will specify
    #   the absolute maximum error of the *rank* of the quantile value that is
    #   returned. This will break down at the edges of the domain (e.g., when
    #   the quantile is 95% or greater).
    #
    #   In the cases that you need to retain the accuracy at the edges of the
    #   domain, use `'req_lo'` (for quantiles close to `0`), `'req_hi'` (for
    #   quantiles close to `1`), or `'req_both'` which computes a REQ sketch for
    #   both variants.
    #
    #   If the method is `'auto'`, and the `quantile` is a non-literal expression,
    #   Polars will select `'req_both'`.
    # @param error [Float]
    #   The allowed rank error as a factor of the number of rows in the expression.
    #   For example: if `error=0.01`, and the approximate quantile is computed
    #   over 1000 rows, the rank of the returned quantile value is (with probability
    #   >99.7%) guaranteed to be at most 10 rows apart from the actual quantile.
    # @param error_tightness [Float]
    #   The accuracy of the approximate-quantile algorithms is calibrated on
    #   shuffled inputs. However, the error bound is not mathematically sound for
    #   all possible inputs (e.g., if any of them has an adversarially "bad" order).
    #   Set this value to `'formal'` to use a (looser) mathematically-sound error
    #   bound, in return for slower performance.
    #
    # @return [Expr]
    #
    # @example Get the approximate median
    #   lf = Polars.select(a: Polars.arange(10_000)).lazy
    #   lf.select(Polars.col("a").approx_quantile(0.5)).collect
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ i64  │
    #   # ╞══════╡
    #   # │ 5000 │
    #   # └──────┘
    #
    # @example Allow for a large error (10% of the rank)
    #   lf.select(
    #     Polars.col("a").approx_quantile(0.5, error: 0.1)
    #   ).collect
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ i64  │
    #   # ╞══════╡
    #   # │ 4997 │
    #   # └──────┘
    #
    # @example Explicitly use an algorithm that is accurate at the high tail
    #   lf.select(
    #     Polars.col("a").approx_quantile(0.999, method: "req_hi", error: 0.1)
    #   ).collect
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ i64  │
    #   # ╞══════╡
    #   # │ 9989 │
    #   # └──────┘
    def approx_quantile(
      quantile,
      method: "auto",
      error: 0.001,
      error_tightness: "empirical"
    )
      if !["auto", "kll", "req_lo", "req_hi", "req_both"].include?(method)
        msg = "`method` must be one of {{'auto', 'kll', 'req_lo', 'req_hi', 'req_both'}}, got #{method.inspect}"
        raise ArgumentError, msg
      end

      if !["empirical", "formal"].include?(error_tightness)
        msg = "`error_tightness` must be one of {{'empirical', 'formal'}}, got #{error_tightness.inspect}"
        raise ArgumentError, msg
      end

      q = quantile.is_a?(Expr) ? quantile._rbexpr : quantile
      wrap_expr(
        _rbexpr.approx_quantile(
          q,
          method,
          error,
          use_formal_bound=error_tightness == "formal"
        )
      )
    end

    # Count null values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [nil, 1, nil],
    #       "b" => [1, 2, 3]
    #     }
    #   )
    #   df.select(Polars.all.null_count)
    #   # =>
    #   # shape: (1, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ u32 ┆ u32 │
    #   # ╞═════╪═════╡
    #   # │ 2   ┆ 0   │
    #   # └─────┴─────┘
    def null_count
      wrap_expr(_rbexpr.null_count)
    end

    # Check whether the expression contains one or more null values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [nil, 1, nil],
    #       "b" => [10, nil, 300],
    #       "c" => [350, 650, 850]
    #     }
    #   )
    #   df.select(Polars.all.has_nulls)
    #   # =>
    #   # shape: (1, 3)
    #   # ┌──────┬──────┬───────┐
    #   # │ a    ┆ b    ┆ c     │
    #   # │ ---  ┆ ---  ┆ ---   │
    #   # │ bool ┆ bool ┆ bool  │
    #   # ╞══════╪══════╪═══════╡
    #   # │ true ┆ true ┆ false │
    #   # └──────┴──────┴───────┘
    def has_nulls
      null_count > 0
    end

    # Get index of first unique value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [8, 9, 10],
    #       "b" => [nil, 4, 4]
    #     }
    #   )
    #   df.select(Polars.col("a").arg_unique)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 0   │
    #   # │ 1   │
    #   # │ 2   │
    #   # └─────┘
    #
    # @example
    #   df.select(Polars.col("b").arg_unique)
    #   # =>
    #   # shape: (2, 1)
    #   # ┌─────┐
    #   # │ b   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 0   │
    #   # │ 1   │
    #   # └─────┘
    def arg_unique
      wrap_expr(_rbexpr.arg_unique)
    end

    # Get unique values of this expression.
    #
    # @param maintain_order [Boolean]
    #   Maintain order of data. This requires more work.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 1, 2]})
    #   df.select(Polars.col("a").unique(maintain_order: true))
    #   # =>
    #   # shape: (2, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # │ 2   │
    #   # └─────┘
    def unique(maintain_order: false)
      if maintain_order
        wrap_expr(_rbexpr.unique_stable)
      else
        wrap_expr(_rbexpr.unique)
      end
    end

    # Get the first value.
    #
    # @param ignore_nulls [Boolean]
    #   Ignore null values (default `false`).
    #   If set to `true`, the first non-null value is returned, otherwise `nil` is
    #   returned if no non-null value exists.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 1, 2]})
    #   df.select(Polars.col("a").first)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # └─────┘
    def first(ignore_nulls: false)
      wrap_expr(_rbexpr.first(ignore_nulls))
    end

    # Get the last value.
    #
    # @param ignore_nulls [Boolean]
    #   Ignore null values (default `false`).
    #   If set to `true`, the last non-null value is returned, otherwise `nil` is
    #   returned if no non-null value exists.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 1, 2]})
    #   df.select(Polars.col("a").last)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 2   │
    #   # └─────┘
    def last(ignore_nulls: false)
      wrap_expr(_rbexpr.last(ignore_nulls))
    end

    # Get the single value.
    #
    # This raises an error if there is not exactly one value.
    #
    # @param allow_empty [Boolean]
    #   Allow having no values to return `null`.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1]})
    #   df.select(Polars.col("a").item)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # └─────┘
    #
    # @example
    #   df.head(0).select(Polars.col("a").item(allow_empty: true))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ i64  │
    #   # ╞══════╡
    #   # │ null │
    #   # └──────┘
    def item(allow_empty: false)
      Utils.wrap_expr(_rbexpr.item(allow_empty))
    end

    # Apply window function over a subgroup.
    #
    # This is similar to a group by + aggregation + self join.
    # Or similar to [window functions in Postgres](https://www.postgresql.org/docs/current/tutorial-window.html).
    #
    # @param partition_by [Object]
    #   Column(s) to group by. Accepts expression input. Strings are parsed as
    #   column names.
    # @param more_exprs [Array]
    #   Additional columns to group by, specified as positional arguments.
    # @param order_by [Object]
    #   Order the window functions/aggregations with the partitioned groups by
    #   the result of the expression passed to `order_by`.
    # @param descending [Boolean]
    #   In case 'order_by' is given, indicate whether to order in ascending or
    #   descending order.
    # @param nulls_last [Boolean]
    #   In case 'order_by' is given, indicate whether to order
    #   the nulls in last position.
    # @param mapping_strategy ['group_to_rows', 'join', 'explode']
    #   - group_to_rows
    #       If the aggregation results in multiple values per group, map them back
    #       to their row position in the DataFrame. This can only be done if each
    #       group yields the same elements before aggregation as after. If the
    #       aggregation results in one scalar value per group, this value will be
    #       mapped to every row.
    #   - join
    #       If the aggregation may result in multiple values per group, join the
    #       values as 'List<group_dtype>' to each row position. Warning: this can be
    #       memory intensive. If the aggregation always results in one scalar value
    #       per group, join this value as '<group_dtype>' to each row position.
    #   - explode
    #       If the aggregation may result in multiple values per group, map each
    #       value to a new row, similar to the results of `group_by` + `agg` +
    #       `explode`. If the aggregation always results in one scalar value per
    #       group, map this value to one row position. Sorting of the given groups
    #       is required if the groups are not part of the window operation for the
    #       operation, otherwise the result would not make sense. This operation
    #       changes the number of rows.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "groups" => ["g1", "g1", "g2"],
    #       "values" => [1, 2, 3]
    #     }
    #   )
    #   df.with_columns(
    #     Polars.col("values").max.over("groups").alias("max_by_group")
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌────────┬────────┬──────────────┐
    #   # │ groups ┆ values ┆ max_by_group │
    #   # │ ---    ┆ ---    ┆ ---          │
    #   # │ str    ┆ i64    ┆ i64          │
    #   # ╞════════╪════════╪══════════════╡
    #   # │ g1     ┆ 1      ┆ 2            │
    #   # │ g1     ┆ 2      ┆ 2            │
    #   # │ g2     ┆ 3      ┆ 3            │
    #   # └────────┴────────┴──────────────┘
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "groups" => [1, 1, 2, 2, 1, 2, 3, 3, 1],
    #       "values" => [1, 2, 3, 4, 5, 6, 7, 8, 8]
    #     }
    #   )
    #   df.lazy
    #     .select([Polars.col("groups").sum.over("groups")])
    #     .collect
    #   # =>
    #   # shape: (9, 1)
    #   # ┌────────┐
    #   # │ groups │
    #   # │ ---    │
    #   # │ i64    │
    #   # ╞════════╡
    #   # │ 4      │
    #   # │ 4      │
    #   # │ 6      │
    #   # │ 6      │
    #   # │ 4      │
    #   # │ 6      │
    #   # │ 6      │
    #   # │ 6      │
    #   # │ 4      │
    #   # └────────┘
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "store_id" => ["a", "a", "b", "b"],
    #       "date" => [Date.new(2024, 9, 18), Date.new(2024, 9, 17), Date.new(2024, 9, 18), Date.new(2024, 9, 16)],
    #       "sales" => [7, 9, 8, 10]
    #     }
    #   )
    #   df.with_columns(
    #     cumulative_sales: Polars.col("sales").cum_sum.over("store_id", order_by: "date")
    #   )
    #   # =>
    #   # shape: (4, 4)
    #   # ┌──────────┬────────────┬───────┬──────────────────┐
    #   # │ store_id ┆ date       ┆ sales ┆ cumulative_sales │
    #   # │ ---      ┆ ---        ┆ ---   ┆ ---              │
    #   # │ str      ┆ date       ┆ i64   ┆ i64              │
    #   # ╞══════════╪════════════╪═══════╪══════════════════╡
    #   # │ a        ┆ 2024-09-18 ┆ 7     ┆ 16               │
    #   # │ a        ┆ 2024-09-17 ┆ 9     ┆ 9                │
    #   # │ b        ┆ 2024-09-18 ┆ 8     ┆ 18               │
    #   # │ b        ┆ 2024-09-16 ┆ 10    ┆ 10               │
    #   # └──────────┴────────────┴───────┴──────────────────┘
    def over(partition_by = nil, *more_exprs, order_by: nil, descending: false, nulls_last: false, mapping_strategy: "group_to_rows")
      partition_by_rbexprs =
        if !partition_by.nil?
          Utils.parse_into_list_of_expressions(partition_by, *more_exprs)
        else
          nil
        end

      order_by_rbexprs = !order_by.nil? ? Utils.parse_into_list_of_expressions(order_by) : nil

      wrap_expr(_rbexpr.over(partition_by_rbexprs, order_by_rbexprs, descending, nulls_last, mapping_strategy))
    end

    # Create rolling groups based on a temporal or integer column.
    #
    # If you have a time series `<t_0, t_1, ..., t_n>`, then by default the
    # windows created will be
    #
    #   * (t_0 - period, t_0]
    #   * (t_1 - period, t_1]
    #   * ...
    #   * (t_n - period, t_n]
    #
    # whereas if you pass a non-default `offset`, then the windows will be
    #
    #   * (t_0 + offset, t_0 + offset + period]
    #   * (t_1 + offset, t_1 + offset + period]
    #   * ...
    #   * (t_n + offset, t_n + offset + period]
    #
    # The `period` and `offset` arguments are created either from a timedelta, or
    # by using the following string language:
    #
    # - 1ns   (1 nanosecond)
    # - 1us   (1 microsecond)
    # - 1ms   (1 millisecond)
    # - 1s    (1 second)
    # - 1m    (1 minute)
    # - 1h    (1 hour)
    # - 1d    (1 calendar day)
    # - 1w    (1 calendar week)
    # - 1mo   (1 calendar month)
    # - 1q    (1 calendar quarter)
    # - 1y    (1 calendar year)
    # - 1i    (1 index count)
    #
    # Or combine them:
    # "3d12h4m25s" # 3 days, 12 hours, 4 minutes, and 25 seconds
    #
    # By "calendar day", we mean the corresponding time on the next day (which may
    # not be 24 hours, due to daylight savings). Similarly for "calendar week",
    # "calendar month", "calendar quarter", and "calendar year".
    #
    # @param index_column [Object]
    #   Column used to group based on the time window.
    #   Often of type Date/Datetime.
    #   This column must be sorted in ascending order.
    #   In case of a rolling group by on indices, dtype needs to be one of
    #   \\\\{UInt32, UInt64, Int32, Int64}. Note that the first three get temporarily
    #   cast to Int64, so if performance matters use an Int64 column.
    # @param period [Object]
    #   Length of the window - must be non-negative.
    # @param offset [Object]
    #   Offset of the window. Default is `-period`.
    # @param closed ['right', 'left', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive).
    #
    # @return [Expr]
    #
    # @example
    #   dates = [
    #     "2020-01-01 13:45:48",
    #     "2020-01-01 16:42:13",
    #     "2020-01-01 16:45:09",
    #     "2020-01-02 18:12:48",
    #     "2020-01-03 19:45:32",
    #     "2020-01-08 23:16:43"
    #   ]
    #   df = Polars::DataFrame.new({"dt" => dates, "a": [3, 7, 5, 9, 2, 1]}).with_columns(
    #     Polars.col("dt").str.strptime(Polars::Datetime).set_sorted
    #   )
    #   df.with_columns(
    #     sum_a: Polars.sum("a").rolling(index_column: "dt", period: "2d"),
    #     min_a: Polars.min("a").rolling(index_column: "dt", period: "2d"),
    #     max_a: Polars.max("a").rolling(index_column: "dt", period: "2d")
    #   )
    #   # =>
    #   # shape: (6, 5)
    #   # ┌─────────────────────┬─────┬───────┬───────┬───────┐
    #   # │ dt                  ┆ a   ┆ sum_a ┆ min_a ┆ max_a │
    #   # │ ---                 ┆ --- ┆ ---   ┆ ---   ┆ ---   │
    #   # │ datetime[μs]        ┆ i64 ┆ i64   ┆ i64   ┆ i64   │
    #   # ╞═════════════════════╪═════╪═══════╪═══════╪═══════╡
    #   # │ 2020-01-01 13:45:48 ┆ 3   ┆ 3     ┆ 3     ┆ 3     │
    #   # │ 2020-01-01 16:42:13 ┆ 7   ┆ 10    ┆ 3     ┆ 7     │
    #   # │ 2020-01-01 16:45:09 ┆ 5   ┆ 15    ┆ 3     ┆ 7     │
    #   # │ 2020-01-02 18:12:48 ┆ 9   ┆ 24    ┆ 3     ┆ 9     │
    #   # │ 2020-01-03 19:45:32 ┆ 2   ┆ 11    ┆ 2     ┆ 9     │
    #   # │ 2020-01-08 23:16:43 ┆ 1   ┆ 1     ┆ 1     ┆ 1     │
    #   # └─────────────────────┴─────┴───────┴───────┴───────┘
    def rolling(
      index_column:,
      period:,
      offset: nil,
      closed: "right"
    )
      index_column_rbexpr = Utils.parse_into_expression(index_column)
      if offset.nil?
        offset = Utils.negate_duration_string(Utils.parse_as_duration_string(period))
      end

      period = Utils.parse_as_duration_string(period)
      offset = Utils.parse_as_duration_string(offset)

      wrap_expr(_rbexpr.rolling(index_column_rbexpr, period, offset, closed))
    end

    # Get mask of unique values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 1, 2]})
    #   df.select(Polars.col("a").is_unique)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌───────┐
    #   # │ a     │
    #   # │ ---   │
    #   # │ bool  │
    #   # ╞═══════╡
    #   # │ false │
    #   # │ false │
    #   # │ true  │
    #   # └───────┘
    def is_unique
      wrap_expr(_rbexpr.is_unique)
    end

    # Get a mask of the first unique value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "num" => [1, 2, 3, 1, 5]
    #     }
    #   )
    #   df.with_columns(Polars.col("num").is_first_distinct.alias("is_first"))
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬──────────┐
    #   # │ num ┆ is_first │
    #   # │ --- ┆ ---      │
    #   # │ i64 ┆ bool     │
    #   # ╞═════╪══════════╡
    #   # │ 1   ┆ true     │
    #   # │ 2   ┆ true     │
    #   # │ 3   ┆ true     │
    #   # │ 1   ┆ false    │
    #   # │ 5   ┆ true     │
    #   # └─────┴──────────┘
    def is_first_distinct
      wrap_expr(_rbexpr.is_first_distinct)
    end

    # Return a boolean mask indicating the last occurrence of each distinct value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 1, 2, 3, 2]})
    #   df.with_columns(Polars.col("a").is_last_distinct.alias("last"))
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬───────┐
    #   # │ a   ┆ last  │
    #   # │ --- ┆ ---   │
    #   # │ i64 ┆ bool  │
    #   # ╞═════╪═══════╡
    #   # │ 1   ┆ false │
    #   # │ 1   ┆ true  │
    #   # │ 2   ┆ false │
    #   # │ 3   ┆ true  │
    #   # │ 2   ┆ true  │
    #   # └─────┴───────┘
    def is_last_distinct
      wrap_expr(_rbexpr.is_last_distinct)
    end

    # Get mask of duplicated values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 1, 2]})
    #   df.select(Polars.col("a").is_duplicated)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌───────┐
    #   # │ a     │
    #   # │ ---   │
    #   # │ bool  │
    #   # ╞═══════╡
    #   # │ true  │
    #   # │ true  │
    #   # │ false │
    #   # └───────┘
    def is_duplicated
      wrap_expr(_rbexpr.is_duplicated)
    end

    # Get a boolean mask of the local maximum peaks.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 4, 5]})
    #   df.select(Polars.col("a").peak_max)
    #   # =>
    #   # shape: (5, 1)
    #   # ┌───────┐
    #   # │ a     │
    #   # │ ---   │
    #   # │ bool  │
    #   # ╞═══════╡
    #   # │ false │
    #   # │ false │
    #   # │ false │
    #   # │ false │
    #   # │ true  │
    #   # └───────┘
    def peak_max
      wrap_expr(_rbexpr.peak_max)
    end

    # Get a boolean mask of the local minimum peaks.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [4, 1, 3, 2, 5]})
    #   df.select(Polars.col("a").peak_min)
    #   # =>
    #   # shape: (5, 1)
    #   # ┌───────┐
    #   # │ a     │
    #   # │ ---   │
    #   # │ bool  │
    #   # ╞═══════╡
    #   # │ false │
    #   # │ true  │
    #   # │ false │
    #   # │ true  │
    #   # │ false │
    #   # └───────┘
    def peak_min
      wrap_expr(_rbexpr.peak_min)
    end

    # Get quantile value.
    #
    # @param quantile [Float]
    #   Quantile between 0.0 and 1.0.
    # @param interpolation ["nearest", "higher", "lower", "midpoint", "linear"]
    #   Interpolation method.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0, 1, 2, 3, 4, 5]})
    #   df.select(Polars.col("a").quantile(0.3))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 2.0 │
    #   # └─────┘
    #
    # @example
    #   df.select(Polars.col("a").quantile(0.3, interpolation: "higher"))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 2.0 │
    #   # └─────┘
    #
    # @example
    #   df.select(Polars.col("a").quantile(0.3, interpolation: "lower"))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 1.0 │
    #   # └─────┘
    #
    # @example
    #   df.select(Polars.col("a").quantile(0.3, interpolation: "midpoint"))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 1.5 │
    #   # └─────┘
    #
    # @example
    #   df.select(Polars.col("a").quantile(0.3, interpolation: "linear"))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 1.5 │
    #   # └─────┘
    def quantile(quantile, interpolation: "nearest")
      quantile = Utils.parse_into_expression(quantile, str_as_lit: false)
      wrap_expr(_rbexpr.quantile(quantile, interpolation))
    end

    # Bin continuous values into discrete categories.
    #
    # @deprecated
    #   Use `bin_intervals` instead. It requires `labels` (pass
    #   `labels: false` for the integer bin index), and takes
    #   `right_closed: true` to keep `cut`'s right-closed bins.
    #
    # @param breaks [Array]
    #   List of unique cut points.
    # @param labels [Array]
    #   Names of the categories. The number of labels must be equal to the number
    #   of cut points plus one.
    # @param left_closed [Boolean]
    #   Set the intervals to be left-closed instead of right-closed.
    # @param include_breaks [Boolean]
    #   Include a column with the right endpoint of the bin each observation falls
    #   in. This will change the data type of the output from a
    #   `Categorical` to a `Struct`.
    #
    # @return [Expr]
    #
    # @example Divide a column into three categories.
    #   df = Polars::DataFrame.new({"foo" => [-2, -1, 0, 1, 2]})
    #   df.with_columns(
    #     Polars.col("foo").cut([-1, 1], labels: ["a", "b", "c"]).alias("cut")
    #   )
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬──────┐
    #   # │ foo ┆ cut  │
    #   # │ --- ┆ ---  │
    #   # │ i64 ┆ enum │
    #   # ╞═════╪══════╡
    #   # │ -2  ┆ a    │
    #   # │ -1  ┆ a    │
    #   # │ 0   ┆ b    │
    #   # │ 1   ┆ b    │
    #   # │ 2   ┆ c    │
    #   # └─────┴──────┘
    #
    # @example Add both the category and the breakpoint.
    #   df.with_columns(
    #     Polars.col("foo").cut([-1, 1], include_breaks: true).alias("cut")
    #   ).unnest("cut")
    #   # =>
    #   # shape: (5, 3)
    #   # ┌─────┬────────────┬────────────┐
    #   # │ foo ┆ breakpoint ┆ category   │
    #   # │ --- ┆ ---        ┆ ---        │
    #   # │ i64 ┆ f64        ┆ enum       │
    #   # ╞═════╪════════════╪════════════╡
    #   # │ -2  ┆ -1.0       ┆ (-inf, -1] │
    #   # │ -1  ┆ -1.0       ┆ (-inf, -1] │
    #   # │ 0   ┆ 1.0        ┆ (-1, 1]    │
    #   # │ 1   ┆ 1.0        ┆ (-1, 1]    │
    #   # │ 2   ┆ inf        ┆ (1, inf]   │
    #   # └─────┴────────────┴────────────┘
    def cut(breaks, labels: nil, left_closed: false, include_breaks: false)
      wrap_expr(_rbexpr.cut(breaks, labels, left_closed, include_breaks))
    end

    # Bin continuous values into discrete categories based on their quantiles.
    #
    # @deprecated
    #   Use `bin_quantiles`, which places the breakpoints at the
    #   quantile values, or `bin_ranks`, which splits on position in
    #   sorted order to give near-equal-sized bins. Both require `labels`
    #   (pass `labels: false` for the integer bin index); `bin_quantiles`
    #   also takes `right_closed: true` to keep `qcut`'s right-closed bins.
    #
    # @param quantiles [Array]
    #   Either a list of quantile probabilities between 0 and 1 or a positive
    #   integer determining the number of bins with uniform probability.
    # @param labels [Array]
    #   Names of the categories. The number of labels must be equal to the number
    #   of categories.
    # @param left_closed [Boolean]
    #   Set the intervals to be left-closed instead of right-closed.
    # @param allow_duplicates [Boolean]
    #   If set to `true`, duplicates in the resulting quantiles are dropped,
    #   rather than raising a `DuplicateError`. This can happen even with unique
    #   probabilities, depending on the data.
    # @param include_breaks [Boolean]
    #   Include a column with the right endpoint of the bin each observation falls
    #   in. This will change the data type of the output from a
    #   `Categorical` to a `Struct`.
    #
    # @return [Expr]
    #
    # @example Divide a column into three categories according to pre-defined quantile probabilities.
    #   df = Polars::DataFrame.new({"foo" => [-2, -1, 0, 1, 2]})
    #   df.with_columns(
    #     Polars.col("foo").qcut([0.25, 0.75], labels: ["a", "b", "c"]).alias("qcut")
    #   )
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬──────┐
    #   # │ foo ┆ qcut │
    #   # │ --- ┆ ---  │
    #   # │ i64 ┆ cat  │
    #   # ╞═════╪══════╡
    #   # │ -2  ┆ a    │
    #   # │ -1  ┆ a    │
    #   # │ 0   ┆ b    │
    #   # │ 1   ┆ b    │
    #   # │ 2   ┆ c    │
    #   # └─────┴──────┘
    #
    # @example Divide a column into two categories using uniform quantile probabilities.
    #   df.with_columns(
    #     Polars.col("foo")
    #       .qcut(2, labels: ["low", "high"], left_closed: true)
    #       .alias("qcut")
    #   )
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬──────┐
    #   # │ foo ┆ qcut │
    #   # │ --- ┆ ---  │
    #   # │ i64 ┆ cat  │
    #   # ╞═════╪══════╡
    #   # │ -2  ┆ low  │
    #   # │ -1  ┆ low  │
    #   # │ 0   ┆ high │
    #   # │ 1   ┆ high │
    #   # │ 2   ┆ high │
    #   # └─────┴──────┘
    #
    # @example Add both the category and the breakpoint.
    #   df.with_columns(
    #     Polars.col("foo").qcut([0.25, 0.75], include_breaks: true).alias("qcut")
    #   ).unnest("qcut")
    #   # =>
    #   # shape: (5, 3)
    #   # ┌─────┬────────────┬────────────┐
    #   # │ foo ┆ breakpoint ┆ category   │
    #   # │ --- ┆ ---        ┆ ---        │
    #   # │ i64 ┆ f64        ┆ cat        │
    #   # ╞═════╪════════════╪════════════╡
    #   # │ -2  ┆ -1.0       ┆ (-inf, -1] │
    #   # │ -1  ┆ -1.0       ┆ (-inf, -1] │
    #   # │ 0   ┆ 1.0        ┆ (-1, 1]    │
    #   # │ 1   ┆ 1.0        ┆ (-1, 1]    │
    #   # │ 2   ┆ inf        ┆ (1, inf]   │
    #   # └─────┴────────────┴────────────┘
    def qcut(quantiles, labels: nil, left_closed: false, allow_duplicates: false, include_breaks: false)
      if quantiles.is_a?(Integer)
        rbexpr = _rbexpr.qcut_uniform(
          quantiles, labels, left_closed, allow_duplicates, include_breaks
        )
      else
        rbexpr = _rbexpr.qcut(
          quantiles, labels, left_closed, allow_duplicates, include_breaks
        )
      end

      wrap_expr(rbexpr)
    end

    # Bin values into discrete intervals delimited by breakpoints.
    #
    # @note
    #   This functionality is considered **experimental**. It may be removed or
    #   changed at any point without it being considered a breaking change.
    #
    # @param intervals [Object]
    #   Strictly ascending breakpoints, or a positive integer giving the number of
    #   equal-width bins over `[min, max]`. Explicit breakpoints may have any
    #   orderable (non-nested) data type; an integer requires numeric input.
    # @param labels [Object]
    #   One label per bin, or `false` to return the integer bin index.
    # @param include_intervals [Boolean]
    #   Return a struct with fields `bin`, `left`, and `right`. The first bin's left
    #   and last bin's right boundary are null.
    # @param right_closed [Boolean]
    #   Use right-closed `(left, right]` rather than left-closed `[left, right)`
    #   bins.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"foo" => [-2, -1, 0, 1, 2]})
    #   df.with_columns(
    #     Polars.col("foo")
    #     .bin_intervals([-1, 1], labels: ["a", "b", "c"])
    #     .alias("bin")
    #   )
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬──────┐
    #   # │ foo ┆ bin  │
    #   # │ --- ┆ ---  │
    #   # │ i64 ┆ enum │
    #   # ╞═════╪══════╡
    #   # │ -2  ┆ a    │
    #   # │ -1  ┆ b    │
    #   # │ 0   ┆ b    │
    #   # │ 1   ┆ c    │
    #   # │ 2   ┆ c    │
    #   # └─────┴──────┘
    def bin_intervals(
      intervals,
      labels:,
      include_intervals: false,
      right_closed: false
    )
      labels_arg = labels == false ? nil : labels.to_a
      if intervals.is_a?(Integer)
        rbexpr = _rbexpr.bin_intervals_uniform(
          intervals, labels_arg, include_intervals, right_closed
        )
      else
        breaks =
          if intervals.is_a?(Series)
            intervals
          else
            Series.new("breaks", intervals)
          end
        rbexpr = _rbexpr.bin_intervals(
          breaks._s, labels_arg, include_intervals, right_closed
        )
      end
      wrap_expr(rbexpr)
    end

    # Bin values into discrete intervals delimited by quantiles of the data.
    #
    # @note
    #   This functionality is considered **experimental**. It may be removed or
    #   changed at any point without it being considered a breaking change.
    #
    # @param quantiles [Object]
    #   Non-decreasing quantiles in `[0, 1]`, or a positive integer giving the
    #   number of bins. Two equal quantiles delimit an empty bin. Input must be
    #   numeric. For quantile `q`, the value of the breakpoint is the sorted value
    #   at `floor(q * (len - 1))`.
    # @param labels [Object]
    #   One label per bin, or `false` to return the integer bin index.
    # @param include_intervals [Boolean]
    #   Return a struct with fields `bin`, `left`, and `right`. The first bin's left
    #   and last bin's right boundary are null.
    # @param right_closed [Boolean]
    #   Use right-closed `(left, right]` rather than left-closed `[left, right)`
    #   bins.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [1, 1, 2, 2]})
    #   df.with_columns(
    #     Polars.col("x")
    #     .bin_quantiles([0.1, 0.25, 0.75], labels: ["a", "b", "c", "d"])
    #     .alias("bin")
    #   )
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬──────┐
    #   # │ x   ┆ bin  │
    #   # │ --- ┆ ---  │
    #   # │ i64 ┆ enum │
    #   # ╞═════╪══════╡
    #   # │ 1   ┆ c    │
    #   # │ 1   ┆ c    │
    #   # │ 2   ┆ d    │
    #   # │ 2   ┆ d    │
    #   # └─────┴──────┘
    def bin_quantiles(
      quantiles,
      labels:,
      include_intervals: false,
      right_closed: false
    )
      labels_arg = labels == false ? nil : labels.to_a
      if quantiles.is_a?(Integer)
        rbexpr = _rbexpr.bin_quantiles_uniform(
          quantiles, labels_arg, include_intervals, right_closed
        )
      else
        rbexpr = _rbexpr.bin_quantiles(
         quantiles.to_a, labels_arg, include_intervals, right_closed
        )
      end
      wrap_expr(rbexpr)
    end

    # Bin values by their position in sorted order.
    #
    # Input must have an orderable data type; nested types (List, Array, and Struct)
    # are not supported.
    #
    # @note
    #   This functionality is considered **experimental**. It may be removed or
    #   changed at any point without it being considered a breaking change.
    #
    # @param ranks [Object]
    #   Non-decreasing cumulative fractions in `[0, 1]`, or a positive integer
    #   giving the number of near-equal-sized bins. Two equal fractions delimit an
    #   empty bin. For an integer, earlier bins receive any remainder.
    # @param labels [Object]
    #   One label per bin, or `false` to return the integer bin index.
    # @param include_intervals [Boolean]
    #   Return a struct with fields `bin`, `left`, and `right`. Boundaries are input
    #   values, not ranks; the first bin's left and last bin's right boundary are
    #   null.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [1, 1, 2, 2]})
    #   df.with_columns(
    #     Polars.col("x")
    #     .bin_ranks([0.25, 0.75], labels: ["low", "mid", "high"])
    #     .alias("bin")
    #   )
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬──────┐
    #   # │ x   ┆ bin  │
    #   # │ --- ┆ ---  │
    #   # │ i64 ┆ enum │
    #   # ╞═════╪══════╡
    #   # │ 1   ┆ low  │
    #   # │ 1   ┆ mid  │
    #   # │ 2   ┆ mid  │
    #   # │ 2   ┆ high │
    #   # └─────┴──────┘
    def bin_ranks(
      ranks,
      labels:,
      include_intervals: false
    )
      labels_arg = labels == false ? nil : labels.to_a
      if ranks.is_a?(Integer)
        rbexpr = _rbexpr.bin_ranks_uniform(
          ranks, labels_arg, include_intervals
        )
      else
        rbexpr = _rbexpr.bin_ranks(ranks.to_a, labels_arg, include_intervals)
      end
      wrap_expr(rbexpr)
    end

    # Get the lengths of runs of identical values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(Polars::Series.new("s", [1, 1, 2, 1, nil, 1, 3, 3]))
    #   df.select(Polars.col("s").rle).unnest("s")
    #   # =>
    #   # shape: (6, 2)
    #   # ┌─────┬───────┐
    #   # │ len ┆ value │
    #   # │ --- ┆ ---   │
    #   # │ u32 ┆ i64   │
    #   # ╞═════╪═══════╡
    #   # │ 2   ┆ 1     │
    #   # │ 1   ┆ 2     │
    #   # │ 1   ┆ 1     │
    #   # │ 1   ┆ null  │
    #   # │ 1   ┆ 1     │
    #   # │ 2   ┆ 3     │
    #   # └─────┴───────┘
    def rle
      wrap_expr(_rbexpr.rle)
    end

    # Map values to run IDs.
    #
    # Similar to RLE, but it maps each value to an ID corresponding to the run into
    # which it falls. This is especially useful when you want to define groups by
    # runs of identical values rather than the values themselves.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 1, 1, 1], "b" => ["x", "x", nil, "y", "y"]})
    #   df.with_columns([Polars.col("a").rle_id.alias("a_r"), Polars.struct(["a", "b"]).rle_id.alias("ab_r")])
    #   # =>
    #   # shape: (5, 4)
    #   # ┌─────┬──────┬─────┬──────┐
    #   # │ a   ┆ b    ┆ a_r ┆ ab_r │
    #   # │ --- ┆ ---  ┆ --- ┆ ---  │
    #   # │ i64 ┆ str  ┆ u32 ┆ u32  │
    #   # ╞═════╪══════╪═════╪══════╡
    #   # │ 1   ┆ x    ┆ 0   ┆ 0    │
    #   # │ 2   ┆ x    ┆ 1   ┆ 1    │
    #   # │ 1   ┆ null ┆ 2   ┆ 2    │
    #   # │ 1   ┆ y    ┆ 2   ┆ 3    │
    #   # │ 1   ┆ y    ┆ 2   ┆ 3    │
    #   # └─────┴──────┴─────┴──────┘
    def rle_id
      wrap_expr(_rbexpr.rle_id)
    end

    # Filter a single column.
    #
    # Mostly useful in an aggregation context. If you want to filter on a DataFrame
    # level, use `LazyFrame#filter`.
    #
    # @param predicates [Array]
    #   Expression(s) that evaluates to a boolean Series.
    # @param constraints [Hash]
    #   Column filters; use `name = value` to filter columns by the supplied value.
    #   Each constraint will behave the same as `Polars.col(name).eq(value)`, and
    #   be implicitly joined with the other filter conditions using `&`.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "group_col" => ["g1", "g1", "g2"],
    #       "b" => [1, 2, 3]
    #     }
    #   )
    #   (
    #     df.group_by("group_col").agg(
    #       [
    #         Polars.col("b").filter(Polars.col("b") < 2).sum.alias("lt"),
    #         Polars.col("b").filter(Polars.col("b") >= 2).sum.alias("gte")
    #       ]
    #     )
    #   ).sort("group_col")
    #   # =>
    #   # shape: (2, 3)
    #   # ┌───────────┬─────┬─────┐
    #   # │ group_col ┆ lt  ┆ gte │
    #   # │ ---       ┆ --- ┆ --- │
    #   # │ str       ┆ i64 ┆ i64 │
    #   # ╞═══════════╪═════╪═════╡
    #   # │ g1        ┆ 1   ┆ 2   │
    #   # │ g2        ┆ 0   ┆ 3   │
    #   # └───────────┴─────┴─────┘
    def filter(*predicates, **constraints)
      predicate = Utils.parse_predicates_constraints_into_expression(
        *predicates, **constraints
      )
      wrap_expr(_rbexpr.filter(predicate))
    end

    # Apply a custom Ruby function to a Series or array of Series.
    #
    # @param return_dtype [Object]
    #   Dtype of the output Series.
    # @param is_elementwise [Boolean]
    #   If set to true this can run in the streaming engine, but may yield
    #   incorrect results in group-by. Ensure you know what you are doing!
    # @param returns_scalar [Boolean]
    #   If the function returns a scalar, by default it will be wrapped in
    #   a list in the output, since the assumption is that the function
    #   always returns something Series-like. If you want to keep the
    #   result as a scalar, set this argument to True.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "sine" => [0.0, 1.0, 0.0, -1.0],
    #       "cosine" => [1.0, 0.0, -1.0, 0.0]
    #     }
    #   )
    #   df.select(Polars.all.map_batches(returns_scalar: true) { |x| x.to_numo.argmax })
    #   # =>
    #   # shape: (1, 2)
    #   # ┌──────┬────────┐
    #   # │ sine ┆ cosine │
    #   # │ ---  ┆ ---    │
    #   # │ i64  ┆ i64    │
    #   # ╞══════╪════════╡
    #   # │ 1    ┆ 0      │
    #   # └──────┴────────┘
    def map_batches(
      return_dtype: nil,
      is_elementwise: false,
      returns_scalar: false,
      &function
    )
      _wrap = lambda do |sl, *args, **kwargs|
        function.(sl[0], *args, **kwargs)
      end

      F.map_batches(
        [self],
        return_dtype: return_dtype,
        is_elementwise: is_elementwise,
        returns_scalar: returns_scalar,
        &_wrap
      )
    end

    # Apply a custom/user-defined function (UDF) in a GroupBy or Projection context.
    #
    # Depending on the context it has the following behavior:
    #
    # * Selection
    #     Expects `f` to be of type Callable[[Any], Any].
    #     Applies a Ruby function over each individual value in the column.
    # * GroupBy
    #     Expects `f` to be of type Callable[[Series], Series].
    #     Applies a Ruby function over each group.
    #
    # Implementing logic using a Ruby function is almost always _significantly_
    # slower and more memory intensive than implementing the same logic using
    # the native expression API because:
    #
    # - The native expression engine runs in Rust; UDFs run in Ruby.
    # - Use of Ruby UDFs forces the DataFrame to be materialized in memory.
    # - Polars-native expressions can be parallelised (UDFs cannot).
    # - Polars-native expressions can be logically optimised (UDFs cannot).
    #
    # Wherever possible you should strongly prefer the native expression API
    # to achieve the best performance.
    #
    # @param return_dtype [Object]
    #   Dtype of the output Series.
    #   If not set, polars will assume that
    #   the dtype remains unchanged.
    #
    # @return [Expr]
    #
    # @example The function is applied to each element of column `'a'`:
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, 3, 1],
    #       "b" => ["a", "b", "c", "c"]
    #     }
    #   )
    #   df.with_columns(
    #     Polars.col("a")
    #     .map_elements(return_dtype: Polars.self_dtype) { |x| x * 2 }
    #     .alias("a_times_2")
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬─────┬───────────┐
    #   # │ a   ┆ b   ┆ a_times_2 │
    #   # │ --- ┆ --- ┆ ---       │
    #   # │ i64 ┆ str ┆ i64       │
    #   # ╞═════╪═════╪═══════════╡
    #   # │ 1   ┆ a   ┆ 2         │
    #   # │ 2   ┆ b   ┆ 4         │
    #   # │ 3   ┆ c   ┆ 6         │
    #   # │ 1   ┆ c   ┆ 2         │
    #   # └─────┴─────┴───────────┘
    def map_elements(
      return_dtype: nil,
      skip_nulls: true,
      pass_name: false,
      strategy: "thread_local",
      &function
    )
      if pass_name
        raise Todo
      else
        wrap_f = lambda do |x, **kwargs|
          return_dtype = kwargs[:return_dtype]
          x.map_elements(return_dtype: return_dtype, skip_nulls: skip_nulls, &function)
        end
      end

      if strategy == "thread_local"
        map_batches(
          return_dtype: return_dtype,
          returns_scalar: false,
          is_elementwise: true,
          &wrap_f
        )
      elsif strategy == "threading"
        raise Todo
      else
        msg = "strategy #{strategy.inspect} is not supported"
        raise ArgumentError, msg
      end
    end

    # Explode a list or utf8 Series.
    #
    # This means that every item is expanded to a new row.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"b" => [[1, 2, 3], [4, 5, 6]]})
    #   df.select(Polars.col("b").explode(empty_as_null: false))
    #   # =>
    #   # shape: (6, 1)
    #   # ┌─────┐
    #   # │ b   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # │ 2   │
    #   # │ 3   │
    #   # │ 4   │
    #   # │ 5   │
    #   # │ 6   │
    #   # └─────┘
    def explode(empty_as_null: false, keep_nulls: true)
      wrap_expr(_rbexpr.explode(empty_as_null, keep_nulls))
    end

    # Take every nth value in the Series and return as a new Series.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"foo" => [1, 2, 3, 4, 5, 6, 7, 8, 9]})
    #   df.select(Polars.col("foo").gather_every(3))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ foo │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # │ 4   │
    #   # │ 7   │
    #   # └─────┘
    def gather_every(n, offset = 0)
      wrap_expr(_rbexpr.gather_every(n, offset))
    end

    # Get the first `n` rows.
    #
    # @param n [Integer]
    #   Number of rows to return.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"foo" => [1, 2, 3, 4, 5, 6, 7]})
    #   df.head(3)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ foo │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # │ 2   │
    #   # │ 3   │
    #   # └─────┘
    def head(n = 10)
      wrap_expr(_rbexpr.head(n))
    end

    # Get the last `n` rows.
    #
    # @param n [Integer]
    #   Number of rows to return.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"foo" => [1, 2, 3, 4, 5, 6, 7]})
    #   df.tail(3)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ foo │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 5   │
    #   # │ 6   │
    #   # │ 7   │
    #   # └─────┘
    def tail(n = 10)
      wrap_expr(_rbexpr.tail(n))
    end

    # Get the first `n` rows.
    #
    # Alias for {#head}.
    #
    # @param n [Integer]
    #   Number of rows to return.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"foo" => [1, 2, 3, 4, 5, 6, 7]})
    #   df.select(Polars.col("foo").limit(3))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ foo │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # │ 2   │
    #   # │ 3   │
    #   # └─────┘
    def limit(n = 10)
      head(n)
    end

    # Method equivalent of bitwise "and" operator `expr & other & ...`.
    #
    # @param others [Array]
    #   One or more integer or boolean expressions to evaluate/combine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "x" => [5, 6, 7, 4, 8],
    #       "y" => [1.5, 2.5, 1.0, 4.0, -5.75],
    #       "z" => [-9, 2, -1, 4, 8]
    #     }
    #   )
    #   df.select(
    #     (Polars.col("x") >= Polars.col("z"))
    #     .and_(
    #       Polars.col("y") >= Polars.col("z"),
    #       Polars.col("y") == Polars.col("y"),
    #       Polars.col("z") <= Polars.col("x"),
    #       Polars.col("y") != Polars.col("x"),
    #     )
    #     .alias("all")
    #   )
    #   # =>
    #   # shape: (5, 1)
    #   # ┌───────┐
    #   # │ all   │
    #   # │ ---   │
    #   # │ bool  │
    #   # ╞═══════╡
    #   # │ true  │
    #   # │ true  │
    #   # │ true  │
    #   # │ false │
    #   # │ false │
    #   # └───────┘
    def and_(*others)
      ([self] + others).reduce(:&)
    end

    # Method equivalent of bitwise "or" operator `expr | other | ...`.
    #
    # @param others [Array]
    #   One or more integer or boolean expressions to evaluate/combine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "x" => [5, 6, 7, 4, 8],
    #       "y" => [1.5, 2.5, 1.0, 4.0, -5.75],
    #       "z" => [-9, 2, -1, 4, 8]
    #     }
    #   )
    #   df.select(
    #     (Polars.col("x") == Polars.col("y"))
    #     .or_(
    #       Polars.col("x") == Polars.col("y"),
    #       Polars.col("y") == Polars.col("z"),
    #       Polars.col("y").cast(Integer) == Polars.col("z"),
    #     )
    #     .alias("any")
    #   )
    #   # =>
    #   # shape: (5, 1)
    #   # ┌───────┐
    #   # │ any   │
    #   # │ ---   │
    #   # │ bool  │
    #   # ╞═══════╡
    #   # │ false │
    #   # │ true  │
    #   # │ false │
    #   # │ true  │
    #   # │ false │
    #   # └───────┘
    def or_(*others)
      ([self] + others).reduce(:|)
    end

    # Method equivalent of equality operator `expr == other`.
    #
    # @param other [Object]
    #   A literal or expression value to compare with.
    #
    # @return [Expr]
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "x" => [1.0, 2.0, Float::NAN, 4.0],
    #       "y" => [2.0, 2.0, Float::NAN, 4.0]
    #     }
    #   )
    #   df.with_columns(
    #     Polars.col("x").eq(Polars.col("y")).alias("x == y")
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬─────┬────────┐
    #   # │ x   ┆ y   ┆ x == y │
    #   # │ --- ┆ --- ┆ ---    │
    #   # │ f64 ┆ f64 ┆ bool   │
    #   # ╞═════╪═════╪════════╡
    #   # │ 1.0 ┆ 2.0 ┆ false  │
    #   # │ 2.0 ┆ 2.0 ┆ true   │
    #   # │ NaN ┆ NaN ┆ true   │
    #   # │ 4.0 ┆ 4.0 ┆ true   │
    #   # └─────┴─────┴────────┘
    def eq(other)
      self == other
    end

    # Method equivalent of equality operator `expr == other` where `nil == nil`.
    #
    # This differs from default `eq` where null values are propagated.
    #
    # @param other [Object]
    #   A literal or expression value to compare with.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     data={
    #       "x" => [1.0, 2.0, Float::NAN, 4.0, nil, nil],
    #       "y" => [2.0, 2.0, Float::NAN, 4.0, 5.0, nil]
    #     }
    #   )
    #   df.with_columns(
    #     Polars.col("x").eq(Polars.col("y")).alias("x eq y"),
    #     Polars.col("x").eq_missing(Polars.col("y")).alias("x eq_missing y")
    #   )
    #   # =>
    #   # shape: (6, 4)
    #   # ┌──────┬──────┬────────┬────────────────┐
    #   # │ x    ┆ y    ┆ x eq y ┆ x eq_missing y │
    #   # │ ---  ┆ ---  ┆ ---    ┆ ---            │
    #   # │ f64  ┆ f64  ┆ bool   ┆ bool           │
    #   # ╞══════╪══════╪════════╪════════════════╡
    #   # │ 1.0  ┆ 2.0  ┆ false  ┆ false          │
    #   # │ 2.0  ┆ 2.0  ┆ true   ┆ true           │
    #   # │ NaN  ┆ NaN  ┆ true   ┆ true           │
    #   # │ 4.0  ┆ 4.0  ┆ true   ┆ true           │
    #   # │ null ┆ 5.0  ┆ null   ┆ false          │
    #   # │ null ┆ null ┆ null   ┆ true           │
    #   # └──────┴──────┴────────┴────────────────┘
    def eq_missing(other)
      other = Utils.parse_into_expression(other, str_as_lit: true)
      wrap_expr(_rbexpr.eq_missing(other))
    end

    # Method equivalent of "greater than or equal" operator `expr >= other`.
    #
    # @param other [Object]
    #     A literal or expression value to compare with.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "x" => [5.0, 4.0, Float::NAN, 2.0],
    #       "y" => [5.0, 3.0, Float::NAN, 1.0]
    #     }
    #   )
    #   df.with_columns(
    #     Polars.col("x").ge(Polars.col("y")).alias("x >= y")
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬─────┬────────┐
    #   # │ x   ┆ y   ┆ x >= y │
    #   # │ --- ┆ --- ┆ ---    │
    #   # │ f64 ┆ f64 ┆ bool   │
    #   # ╞═════╪═════╪════════╡
    #   # │ 5.0 ┆ 5.0 ┆ true   │
    #   # │ 4.0 ┆ 3.0 ┆ true   │
    #   # │ NaN ┆ NaN ┆ true   │
    #   # │ 2.0 ┆ 1.0 ┆ true   │
    #   # └─────┴─────┴────────┘
    def ge(other)
      self >= other
    end

    # Method equivalent of "greater than" operator `expr > other`.
    #
    # @param other [Object]
    #   A literal or expression value to compare with.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "x" => [5.0, 4.0, Float::NAN, 2.0],
    #       "y" => [5.0, 3.0, Float::NAN, 1.0]
    #     }
    #   )
    #   df.with_columns(
    #       Polars.col("x").gt(Polars.col("y")).alias("x > y")
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬─────┬───────┐
    #   # │ x   ┆ y   ┆ x > y │
    #   # │ --- ┆ --- ┆ ---   │
    #   # │ f64 ┆ f64 ┆ bool  │
    #   # ╞═════╪═════╪═══════╡
    #   # │ 5.0 ┆ 5.0 ┆ false │
    #   # │ 4.0 ┆ 3.0 ┆ true  │
    #   # │ NaN ┆ NaN ┆ false │
    #   # │ 2.0 ┆ 1.0 ┆ true  │
    #   # └─────┴─────┴───────┘
    def gt(other)
      self > other
    end

    # Method equivalent of "less than or equal" operator `expr <= other`.
    #
    # @param other [Object]
    #   A literal or expression value to compare with.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "x" => [5.0, 4.0, Float::NAN, 0.5],
    #       "y" => [5.0, 3.5, Float::NAN, 2.0]
    #     }
    #   )
    #   df.with_columns(
    #     Polars.col("x").le(Polars.col("y")).alias("x <= y")
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬─────┬────────┐
    #   # │ x   ┆ y   ┆ x <= y │
    #   # │ --- ┆ --- ┆ ---    │
    #   # │ f64 ┆ f64 ┆ bool   │
    #   # ╞═════╪═════╪════════╡
    #   # │ 5.0 ┆ 5.0 ┆ true   │
    #   # │ 4.0 ┆ 3.5 ┆ false  │
    #   # │ NaN ┆ NaN ┆ true   │
    #   # │ 0.5 ┆ 2.0 ┆ true   │
    #   # └─────┴─────┴────────┘
    def le(other)
      self <= other
    end

    # Method equivalent of "less than" operator `expr < other`.
    #
    # @param other [Object]
    #   A literal or expression value to compare with.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "x" => [1.0, 2.0, Float::NAN, 3.0],
    #       "y" => [2.0, 2.0, Float::NAN, 4.0]
    #     }
    #   )
    #   df.with_columns(
    #     Polars.col("x").lt(Polars.col("y")).alias("x < y"),
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬─────┬───────┐
    #   # │ x   ┆ y   ┆ x < y │
    #   # │ --- ┆ --- ┆ ---   │
    #   # │ f64 ┆ f64 ┆ bool  │
    #   # ╞═════╪═════╪═══════╡
    #   # │ 1.0 ┆ 2.0 ┆ true  │
    #   # │ 2.0 ┆ 2.0 ┆ false │
    #   # │ NaN ┆ NaN ┆ false │
    #   # │ 3.0 ┆ 4.0 ┆ true  │
    #   # └─────┴─────┴───────┘
    def lt(other)
      self < other
    end

    # Method equivalent of inequality operator `expr != other`.
    #
    # @param other [Object]
    #   A literal or expression value to compare with.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "x" => [1.0, 2.0, Float::NAN, 4.0],
    #       "y" => [2.0, 2.0, Float::NAN, 4.0]
    #     }
    #   )
    #   df.with_columns(
    #     Polars.col("x").ne(Polars.col("y")).alias("x != y"),
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬─────┬────────┐
    #   # │ x   ┆ y   ┆ x != y │
    #   # │ --- ┆ --- ┆ ---    │
    #   # │ f64 ┆ f64 ┆ bool   │
    #   # ╞═════╪═════╪════════╡
    #   # │ 1.0 ┆ 2.0 ┆ true   │
    #   # │ 2.0 ┆ 2.0 ┆ false  │
    #   # │ NaN ┆ NaN ┆ false  │
    #   # │ 4.0 ┆ 4.0 ┆ false  │
    #   # └─────┴─────┴────────┘
    def ne(other)
      self != other
    end

    # Method equivalent of equality operator `expr != other` where `nil == nil`.
    #
    # This differs from default `ne` where null values are propagated.
    #
    # @param other [Object]
    #   A literal or expression value to compare with.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "x" => [1.0, 2.0, Float::NAN, 4.0, nil, nil],
    #       "y" => [2.0, 2.0, Float::NAN, 4.0, 5.0, nil]
    #     }
    #   )
    #   df.with_columns(
    #     Polars.col("x").ne(Polars.col("y")).alias("x ne y"),
    #     Polars.col("x").ne_missing(Polars.col("y")).alias("x ne_missing y")
    #   )
    #   # =>
    #   # shape: (6, 4)
    #   # ┌──────┬──────┬────────┬────────────────┐
    #   # │ x    ┆ y    ┆ x ne y ┆ x ne_missing y │
    #   # │ ---  ┆ ---  ┆ ---    ┆ ---            │
    #   # │ f64  ┆ f64  ┆ bool   ┆ bool           │
    #   # ╞══════╪══════╪════════╪════════════════╡
    #   # │ 1.0  ┆ 2.0  ┆ true   ┆ true           │
    #   # │ 2.0  ┆ 2.0  ┆ false  ┆ false          │
    #   # │ NaN  ┆ NaN  ┆ false  ┆ false          │
    #   # │ 4.0  ┆ 4.0  ┆ false  ┆ false          │
    #   # │ null ┆ 5.0  ┆ null   ┆ true           │
    #   # │ null ┆ null ┆ null   ┆ false          │
    #   # └──────┴──────┴────────┴────────────────┘
    def ne_missing(other)
      other = Utils.parse_into_expression(other, str_as_lit: true)
      wrap_expr(_rbexpr.neq_missing(other))
    end

    # Method equivalent of addition operator `expr + other`.
    #
    # @param other [Object]
    #   numeric or string value; accepts expression input.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [1, 2, 3, 4, 5]})
    #   df.with_columns(
    #     Polars.col("x").add(2).alias("x+int"),
    #     Polars.col("x").add(Polars.col("x").cum_prod).alias("x+expr")
    #   )
    #   # =>
    #   # shape: (5, 3)
    #   # ┌─────┬───────┬────────┐
    #   # │ x   ┆ x+int ┆ x+expr │
    #   # │ --- ┆ ---   ┆ ---    │
    #   # │ i64 ┆ i64   ┆ i64    │
    #   # ╞═════╪═══════╪════════╡
    #   # │ 1   ┆ 3     ┆ 2      │
    #   # │ 2   ┆ 4     ┆ 4      │
    #   # │ 3   ┆ 5     ┆ 9      │
    #   # │ 4   ┆ 6     ┆ 28     │
    #   # │ 5   ┆ 7     ┆ 125    │
    #   # └─────┴───────┴────────┘
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {"x" => ["a", "d", "g"], "y": ["b", "e", "h"], "z": ["c", "f", "i"]}
    #   )
    #   df.with_columns(Polars.col("x").add(Polars.col("y")).add(Polars.col("z")).alias("xyz"))
    #   # =>
    #   # shape: (3, 4)
    #   # ┌─────┬─────┬─────┬─────┐
    #   # │ x   ┆ y   ┆ z   ┆ xyz │
    #   # │ --- ┆ --- ┆ --- ┆ --- │
    #   # │ str ┆ str ┆ str ┆ str │
    #   # ╞═════╪═════╪═════╪═════╡
    #   # │ a   ┆ b   ┆ c   ┆ abc │
    #   # │ d   ┆ e   ┆ f   ┆ def │
    #   # │ g   ┆ h   ┆ i   ┆ ghi │
    #   # └─────┴─────┴─────┴─────┘
    def add(other)
      self + other
    end

    # Method equivalent of integer division operator `expr // other`.
    #
    # @param other [Object]
    #   Numeric literal or expression value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [1, 2, 3, 4, 5]})
    #   df.with_columns(
    #     Polars.col("x").truediv(2).alias("x/2"),
    #     Polars.col("x").floordiv(2).alias("x//2")
    #   )
    #   # =>
    #   # shape: (5, 3)
    #   # ┌─────┬─────┬──────┐
    #   # │ x   ┆ x/2 ┆ x//2 │
    #   # │ --- ┆ --- ┆ ---  │
    #   # │ i64 ┆ f64 ┆ i64  │
    #   # ╞═════╪═════╪══════╡
    #   # │ 1   ┆ 0.5 ┆ 0    │
    #   # │ 2   ┆ 1.0 ┆ 1    │
    #   # │ 3   ┆ 1.5 ┆ 1    │
    #   # │ 4   ┆ 2.0 ┆ 2    │
    #   # │ 5   ┆ 2.5 ┆ 2    │
    #   # └─────┴─────┴──────┘
    def floordiv(other)
      wrap_expr(_rbexpr.floordiv(_to_rbexpr(other)))
    end

    # Divide, rounding the quotient toward zero.
    #
    # Unlike `floordiv`, which rounds down, this rounds a negative quotient up,
    # as integer division does in C and Rust. The result has the same data type
    # as `floordiv`'s.
    #
    # @param other [Object]
    #   Numeric literal or expression value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [-5, -4, 4, 5]})
    #   df.with_columns(
    #     Polars.col("x").floordiv(2).alias("x//2"),
    #     Polars.col("x").truncdiv(2).alias("truncdiv(x, 2)")
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬──────┬────────────────┐
    #   # │ x   ┆ x//2 ┆ truncdiv(x, 2) │
    #   # │ --- ┆ ---  ┆ ---            │
    #   # │ i64 ┆ i64  ┆ i64            │
    #   # ╞═════╪══════╪════════════════╡
    #   # │ -5  ┆ -3   ┆ -2             │
    #   # │ -4  ┆ -2   ┆ -2             │
    #   # │ 4   ┆ 2    ┆ 2              │
    #   # │ 5   ┆ 2    ┆ 2              │
    #   # └─────┴──────┴────────────────┘
    def truncdiv(other)
      wrap_expr(_rbexpr.trunc_div(Utils.parse_into_expression(other)))
    end

    # Method equivalent of modulus operator `expr % other`.
    #
    # @param other [Object]
    #   Numeric literal or expression value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [0, 1, 2, 3, 4]})
    #   df.with_columns(Polars.col("x").mod(2).alias("x%2"))
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬─────┐
    #   # │ x   ┆ x%2 │
    #   # │ --- ┆ --- │
    #   # │ i64 ┆ i64 │
    #   # ╞═════╪═════╡
    #   # │ 0   ┆ 0   │
    #   # │ 1   ┆ 1   │
    #   # │ 2   ┆ 0   │
    #   # │ 3   ┆ 1   │
    #   # │ 4   ┆ 0   │
    #   # └─────┴─────┘
    def mod(other)
      self % other
    end

    # Method equivalent of multiplication operator `expr * other`.
    #
    # @param other [Object]
    #   Numeric literal or expression value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [1, 2, 4, 8, 16]})
    #   df.with_columns(
    #     Polars.col("x").mul(2).alias("x*2"),
    #     Polars.col("x").mul(Polars.col("x").log(2)).alias("x * xlog2"),
    #   )
    #   # =>
    #   # shape: (5, 3)
    #   # ┌─────┬─────┬───────────┐
    #   # │ x   ┆ x*2 ┆ x * xlog2 │
    #   # │ --- ┆ --- ┆ ---       │
    #   # │ i64 ┆ i64 ┆ f64       │
    #   # ╞═════╪═════╪═══════════╡
    #   # │ 1   ┆ 2   ┆ 0.0       │
    #   # │ 2   ┆ 4   ┆ 2.0       │
    #   # │ 4   ┆ 8   ┆ 8.0       │
    #   # │ 8   ┆ 16  ┆ 24.0      │
    #   # │ 16  ┆ 32  ┆ 64.0      │
    #   # └─────┴─────┴───────────┘
    def mul(other)
      self * other
    end

    # Method equivalent of subtraction operator `expr - other`.
    #
    # @param other [Object]
    #   Numeric literal or expression value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [0, 1, 2, 3, 4]})
    #   df.with_columns(
    #     Polars.col("x").sub(2).alias("x-2"),
    #     Polars.col("x").sub(Polars.col("x").cum_sum).alias("x-expr"),
    #   )
    #   # =>
    #   # shape: (5, 3)
    #   # ┌─────┬─────┬────────┐
    #   # │ x   ┆ x-2 ┆ x-expr │
    #   # │ --- ┆ --- ┆ ---    │
    #   # │ i64 ┆ i64 ┆ i64    │
    #   # ╞═════╪═════╪════════╡
    #   # │ 0   ┆ -2  ┆ 0      │
    #   # │ 1   ┆ -1  ┆ 0      │
    #   # │ 2   ┆ 0   ┆ -1     │
    #   # │ 3   ┆ 1   ┆ -3     │
    #   # │ 4   ┆ 2   ┆ -6     │
    #   # └─────┴─────┴────────┘
    def sub(other)
      self - other
    end

    # Method equivalent of unary minus operator `-expr`.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-1, 0, 2, nil]})
    #   df.with_columns(Polars.col("a").neg)
    #   # =>
    #   # shape: (4, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ i64  │
    #   # ╞══════╡
    #   # │ 1    │
    #   # │ 0    │
    #   # │ -2   │
    #   # │ null │
    #   # └──────┘
    def neg
      -self
    end

    # Method equivalent of float division operator `expr / other`.
    #
    # @param other [Object]
    #   Numeric literal or expression value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {"x" => [-2, -1, 0, 1, 2], "y" => [0.5, 0.0, 0.0, -4.0, -0.5]}
    #   )
    #   df.with_columns(
    #     Polars.col("x").truediv(2).alias("x/2"),
    #     Polars.col("x").truediv(Polars.col("y")).alias("x/y")
    #   )
    #   # =>
    #   # shape: (5, 4)
    #   # ┌─────┬──────┬──────┬───────┐
    #   # │ x   ┆ y    ┆ x/2  ┆ x/y   │
    #   # │ --- ┆ ---  ┆ ---  ┆ ---   │
    #   # │ i64 ┆ f64  ┆ f64  ┆ f64   │
    #   # ╞═════╪══════╪══════╪═══════╡
    #   # │ -2  ┆ 0.5  ┆ -1.0 ┆ -4.0  │
    #   # │ -1  ┆ 0.0  ┆ -0.5 ┆ -inf  │
    #   # │ 0   ┆ 0.0  ┆ 0.0  ┆ NaN   │
    #   # │ 1   ┆ -4.0 ┆ 0.5  ┆ -0.25 │
    #   # │ 2   ┆ -0.5 ┆ 1.0  ┆ -4.0  │
    #   # └─────┴──────┴──────┴───────┘
    def truediv(other)
      self / other
    end

    # Raise expression to the power of exponent.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [1, 2, 4, 8]})
    #   df.with_columns(
    #     Polars.col("x").pow(3).alias("cube"),
    #     Polars.col("x").pow(Polars.col("x").log(2)).alias("x ** xlog2")
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬──────┬────────────┐
    #   # │ x   ┆ cube ┆ x ** xlog2 │
    #   # │ --- ┆ ---  ┆ ---        │
    #   # │ i64 ┆ i64  ┆ f64        │
    #   # ╞═════╪══════╪════════════╡
    #   # │ 1   ┆ 1    ┆ 1.0        │
    #   # │ 2   ┆ 8    ┆ 2.0        │
    #   # │ 4   ┆ 64   ┆ 16.0       │
    #   # │ 8   ┆ 512  ┆ 512.0      │
    #   # └─────┴──────┴────────────┘
    def pow(exponent)
      self**exponent
    end

    # Method equivalent of bitwise exclusive-or operator `expr ^ other`.
    #
    # @param other [Object]
    #   Integer or boolean value; accepts expression input.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {"x" => [true, false, true, false], "y" => [true, true, false, false]}
    #   )
    #   df.with_columns(Polars.col("x").xor(Polars.col("y")).alias("x ^ y"))
    #   # =>
    #   # shape: (4, 3)
    #   # ┌───────┬───────┬───────┐
    #   # │ x     ┆ y     ┆ x ^ y │
    #   # │ ---   ┆ ---   ┆ ---   │
    #   # │ bool  ┆ bool  ┆ bool  │
    #   # ╞═══════╪═══════╪═══════╡
    #   # │ true  ┆ true  ┆ false │
    #   # │ false ┆ true  ┆ true  │
    #   # │ true  ┆ false ┆ true  │
    #   # │ false ┆ false ┆ false │
    #   # └───────┴───────┴───────┘
    def xor(other)
      self ^ other
    end

    # Check if elements of this expression are present in the other Series.
    #
    # @param other [Object]
    #   Series or array of primitive type.
    # @param nulls_equal [Boolean]
    #   If true, treat null as a distinct value. Null values will not propagate.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {"sets" => [[1, 2, 3], [1, 2], [9, 10]], "optional_members" => [1, 2, 3]}
    #   )
    #   df.with_columns(contains: Polars.col("optional_members").is_in("sets"))
    #   # =>
    #   # shape: (3, 3)
    #   # ┌───────────┬──────────────────┬──────────┐
    #   # │ sets      ┆ optional_members ┆ contains │
    #   # │ ---       ┆ ---              ┆ ---      │
    #   # │ list[i64] ┆ i64              ┆ bool     │
    #   # ╞═══════════╪══════════════════╪══════════╡
    #   # │ [1, 2, 3] ┆ 1                ┆ true     │
    #   # │ [1, 2]    ┆ 2                ┆ true     │
    #   # │ [9, 10]   ┆ 3                ┆ false    │
    #   # └───────────┴──────────────────┴──────────┘
    def is_in(other, nulls_equal: false)
      other = Utils.parse_into_expression(other)
      wrap_expr(_rbexpr.is_in(other, nulls_equal))
    end
    alias_method :in?, :is_in

    # Repeat the elements in this Series as specified in the given expression.
    #
    # The repeated elements are expanded into a `List`.
    #
    # @param by [Object]
    #   Numeric column that determines how often the values will be repeated.
    #   The column will be coerced to UInt32. Give this dtype to make the coercion a
    #   no-op.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => ["x", "y", "z"],
    #       "n" => [1, 2, 3]
    #     }
    #   )
    #   df.select(Polars.col("a").repeat_by("n"))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────────────────┐
    #   # │ a               │
    #   # │ ---             │
    #   # │ list[str]       │
    #   # ╞═════════════════╡
    #   # │ ["x"]           │
    #   # │ ["y", "y"]      │
    #   # │ ["z", "z", "z"] │
    #   # └─────────────────┘
    def repeat_by(by)
      by = Utils.parse_into_expression(by, str_as_lit: false)
      wrap_expr(_rbexpr.repeat_by(by))
    end

    # Check if this expression is between start and end.
    #
    # @param lower_bound [Object]
    #   Lower bound as primitive type or datetime.
    # @param upper_bound [Object]
    #   Upper bound as primitive type or datetime.
    # @param closed ["both", "left", "right", "none"]
    #   Define which sides of the interval are closed (inclusive).
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"num" => [1, 2, 3, 4, 5]})
    #   df.with_columns(Polars.col("num").is_between(2, 4).alias("is_between"))
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬────────────┐
    #   # │ num ┆ is_between │
    #   # │ --- ┆ ---        │
    #   # │ i64 ┆ bool       │
    #   # ╞═════╪════════════╡
    #   # │ 1   ┆ false      │
    #   # │ 2   ┆ true       │
    #   # │ 3   ┆ true       │
    #   # │ 4   ┆ true       │
    #   # │ 5   ┆ false      │
    #   # └─────┴────────────┘
    #
    # @example Use the `closed` argument to include or exclude the values at the bounds:
    #   df.with_columns(
    #     Polars.col("num").is_between(2, 4, closed: "left").alias("is_between")
    #   )
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬────────────┐
    #   # │ num ┆ is_between │
    #   # │ --- ┆ ---        │
    #   # │ i64 ┆ bool       │
    #   # ╞═════╪════════════╡
    #   # │ 1   ┆ false      │
    #   # │ 2   ┆ true       │
    #   # │ 3   ┆ true       │
    #   # │ 4   ┆ false      │
    #   # │ 5   ┆ false      │
    #   # └─────┴────────────┘
    #
    # @example You can also use strings as well as numeric/temporal values:
    #   df = Polars::DataFrame.new({"a" => ["a", "b", "c", "d", "e"]})
    #   df.with_columns(
    #     Polars.col("a")
    #       .is_between(Polars.lit("a"), Polars.lit("c"), closed: "both")
    #       .alias("is_between")
    #   )
    #   # =>
    #   # shape: (5, 2)
    #   # ┌─────┬────────────┐
    #   # │ a   ┆ is_between │
    #   # │ --- ┆ ---        │
    #   # │ str ┆ bool       │
    #   # ╞═════╪════════════╡
    #   # │ a   ┆ true       │
    #   # │ b   ┆ true       │
    #   # │ c   ┆ true       │
    #   # │ d   ┆ false      │
    #   # │ e   ┆ false      │
    #   # └─────┴────────────┘
    def is_between(lower_bound, upper_bound, closed: "both")
      lower_bound = Utils.parse_into_expression(lower_bound)
      upper_bound = Utils.parse_into_expression(upper_bound)

      wrap_expr(
        _rbexpr.is_between(lower_bound, upper_bound, closed)
      )
    end

    # Check if this expression is close, i.e. almost equal, to the other expression.
    #
    # @param abs_tol [Float]
    #   Absolute tolerance. This is the maximum allowed absolute difference between
    #   two values. Must be non-negative.
    # @param rel_tol [Float]
    #   Relative tolerance. This is the maximum allowed difference between two
    #   values, relative to the larger absolute value. Must be in the range [0, 1).
    # @param nans_equal [Boolean]
    #   Whether NaN values should be considered equal.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.5, 2.0, 2.5], "b" => [1.55, 2.2, 3.0]})
    #   df.with_columns(Polars.col("a").is_close("b", abs_tol: 0.1).alias("is_close"))
    #   # =>
    #   # shape: (3, 3)
    #   # ┌─────┬──────┬──────────┐
    #   # │ a   ┆ b    ┆ is_close │
    #   # │ --- ┆ ---  ┆ ---      │
    #   # │ f64 ┆ f64  ┆ bool     │
    #   # ╞═════╪══════╪══════════╡
    #   # │ 1.5 ┆ 1.55 ┆ true     │
    #   # │ 2.0 ┆ 2.2  ┆ false    │
    #   # │ 2.5 ┆ 3.0  ┆ false    │
    #   # └─────┴──────┴──────────┘
    def is_close(
      other,
      abs_tol: 0.0,
      rel_tol: 1.0e-09,
      nans_equal: false
    )
      other = Utils.parse_into_expression(other)
      wrap_expr(_rbexpr.is_close(other, abs_tol, rel_tol, nans_equal))
    end

    # Checks if an expression is sorted.
    #
    # If `descending` and/or `nulls_last` are nil, it will check `true` and `false`
    # for the unspecified option(s), and return `true` if the expression is sorted
    # under any combination of those settings.
    #
    # @param descending [Boolean]
    #   Checks if the expression is sorted in descending order.
    #   Defaults to false.
    # @param nulls_last [Boolean]
    #   Consider null values as being ordered last when checking sortedness.
    #   Defaults to false.
    #
    # @return [Expr]
    #
    # @example Check if a column is sorted in ascending order.
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 4]})
    #   df.select(Polars.col("a").is_sorted)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ bool │
    #   # ╞══════╡
    #   # │ true │
    #   # └──────┘
    #
    # @example Check if a column is sorted in descending order.
    #   df = Polars::DataFrame.new({"a" => [4, 3, 2, 1]})
    #   df.select(Polars.col("a").is_sorted(descending: true))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ bool │
    #   # ╞══════╡
    #   # │ true │
    #   # └──────┘
    #
    # @example Check if a column is sorted in either direction.
    #   df = Polars::DataFrame.new({"a" => [4, 3, 2, 1]})
    #   df.select(Polars.col("a").is_sorted(descending: nil))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ bool │
    #   # ╞══════╡
    #   # │ true │
    #   # └──────┘
    def is_sorted(
      descending: false,
      nulls_last: false
    )
      wrap_expr(_rbexpr.is_sorted(descending, nulls_last))
    end

    # Hash the elements in the selection.
    #
    # The hash value is of type `UInt64`.
    #
    # @param seed [Integer]
    #   Random seed parameter. Defaults to 0.
    # @param seed_1 [Integer]
    #   Random seed parameter. Defaults to `seed` if not set.
    # @param seed_2 [Integer]
    #   Random seed parameter. Defaults to `seed` if not set.
    # @param seed_3 [Integer]
    #   Random seed parameter. Defaults to `seed` if not set.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, nil],
    #       "b" => ["x", nil, "z"]
    #     }
    #   )
    #   df.with_columns(Polars.all.hash_(10, 20, 30, 40))
    #   # =>
    #   # shape: (3, 2)
    #   # ┌──────────────────────┬──────────────────────┐
    #   # │ a                    ┆ b                    │
    #   # │ ---                  ┆ ---                  │
    #   # │ u64                  ┆ u64                  │
    #   # ╞══════════════════════╪══════════════════════╡
    #   # │ 4629889412789719550  ┆ 6959506404929392568  │
    #   # │ 16386608652769605760 ┆ 11638928888656214026 │
    #   # │ 11638928888656214026 ┆ 11040941213715918520 │
    #   # └──────────────────────┴──────────────────────┘
    def hash_(seed = 0, seed_1 = nil, seed_2 = nil, seed_3 = nil)
      k0 = seed
      k1 = seed_1.nil? ? seed : seed_1
      k2 = seed_2.nil? ? seed : seed_2
      k3 = seed_3.nil? ? seed : seed_3
      wrap_expr(_rbexpr._hash(k0, k1, k2, k3))
    end

    # Reinterpret the underlying bits as a signed/unsigned integer or float.
    #
    # This operation is only allowed for numeric types of the same size.
    # For lower bits numbers, you can safely use the cast operation.
    #
    # Either `signed` or `dtype` can be specified.
    #
    # @param signed [Boolean]
    #   If true, reinterpret as signed integer. Otherwise, reinterpret
    #   as unsigned integer.
    # @param dtype [Object]
    #   DataType to reinterpret to.
    #
    # @return [Expr]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 1, 2], dtype: Polars::UInt64)
    #   df = Polars::DataFrame.new([s])
    #   df.select(
    #     [
    #       Polars.col("a").reinterpret(dtype: Polars::Int64).alias("reinterpreted"),
    #       Polars.col("a").alias("original")
    #     ]
    #   )
    #   # =>
    #   # shape: (3, 2)
    #   # ┌───────────────┬──────────┐
    #   # │ reinterpreted ┆ original │
    #   # │ ---           ┆ ---      │
    #   # │ i64           ┆ u64      │
    #   # ╞═══════════════╪══════════╡
    #   # │ 1             ┆ 1        │
    #   # │ 1             ┆ 1        │
    #   # │ 2             ┆ 2        │
    #   # └───────────────┴──────────┘
    def reinterpret(signed: nil, dtype: nil)
      if signed.nil? == dtype.nil?
        msg = "reinterpret requires exactly one of `signed` or `dtype` to be specified"
        raise ArgumentError, msg
      end

      wrap_expr(_rbexpr.reinterpret(signed, dtype))
    end

    # Print the value that this expression evaluates to and pass on the value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"foo" => [1, 1, 2]})
    #   df.select(Polars.col("foo").cum_sum.inspect_("value is: %s").alias("bar"))
    #   # =>
    #   # value is: shape: (3,)
    #   # Series: 'foo' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         4
    #   # ]
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ bar │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # │ 2   │
    #   # │ 4   │
    #   # └─────┘
    def inspect_(fmt = "%s")
      inspect = lambda do |s|
        puts(fmt % [s])
        s
      end

      map_batches(return_dtype: F.dtype_of(self), &inspect)
    end

    # Fill nulls with linear interpolation over missing values.
    #
    # Can also be used to regrid data to a new grid - see examples below.
    #
    # @return [Expr]
    #
    # @example Fill nulls with linear interpolation
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, nil, 3],
    #       "b" => [1.0, Float::NAN, 3.0]
    #     }
    #   )
    #   df.select(Polars.all.interpolate)
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬─────┐
    #   # │ a   ┆ b   │
    #   # │ --- ┆ --- │
    #   # │ f64 ┆ f64 │
    #   # ╞═════╪═════╡
    #   # │ 1.0 ┆ 1.0 │
    #   # │ 2.0 ┆ NaN │
    #   # │ 3.0 ┆ 3.0 │
    #   # └─────┴─────┘
    def interpolate(method: "linear")
      wrap_expr(_rbexpr.interpolate(method))
    end

    # Fill null values using interpolation based on another column.
    #
    # @param by [Expr] Column to interpolate values based on.
    #
    # @return [Expr]
    #
    # @example Fill null values using linear interpolation.
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, nil, nil, 3],
    #       "b" => [1, 2, 7, 8]
    #     }
    #   )
    #   df.with_columns(a_interpolated: Polars.col("a").interpolate_by("b"))
    #   # =>
    #   # shape: (4, 3)
    #   # ┌──────┬─────┬────────────────┐
    #   # │ a    ┆ b   ┆ a_interpolated │
    #   # │ ---  ┆ --- ┆ ---            │
    #   # │ i64  ┆ i64 ┆ f64            │
    #   # ╞══════╪═════╪════════════════╡
    #   # │ 1    ┆ 1   ┆ 1.0            │
    #   # │ null ┆ 2   ┆ 1.285714       │
    #   # │ null ┆ 7   ┆ 2.714286       │
    #   # │ 3    ┆ 8   ┆ 3.0            │
    #   # └──────┴─────┴────────────────┘
    def interpolate_by(by)
      by = Utils.parse_into_expression(by)
      wrap_expr(_rbexpr.interpolate_by(by))
    end

    # Apply a rolling min based on another column.
    #
    # @param by [String]
    #   This column must be of dtype Datetime or Date.
    # @param window_size [String]
    #   The length of the window. Can be a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 calendar day)
    #   - 1w    (1 calendar week)
    #   - 1mo   (1 calendar month)
    #   - 1q    (1 calendar quarter)
    #   - 1y    (1 calendar year)
    #
    #   By "calendar day", we mean the corresponding time on the next day
    #   (which may not be 24 hours, due to daylight savings). Similarly for
    #   "calendar week", "calendar month", "calendar quarter", and
    #   "calendar year".
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    #
    # @return [Expr]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example Create a DataFrame with a datetime column and a row number column
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   df_temporal = Polars::DataFrame.new(
    #     {"date" => Polars.datetime_range(start, stop, "1h", eager: true)}
    #   ).with_row_index
    #   # =>
    #   # shape: (25, 2)
    #   # ┌───────┬─────────────────────┐
    #   # │ index ┆ date                │
    #   # │ ---   ┆ ---                 │
    #   # │ u32   ┆ datetime[ns]        │
    #   # ╞═══════╪═════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 │
    #   # │ 1     ┆ 2001-01-01 01:00:00 │
    #   # │ 2     ┆ 2001-01-01 02:00:00 │
    #   # │ 3     ┆ 2001-01-01 03:00:00 │
    #   # │ 4     ┆ 2001-01-01 04:00:00 │
    #   # │ …     ┆ …                   │
    #   # │ 20    ┆ 2001-01-01 20:00:00 │
    #   # │ 21    ┆ 2001-01-01 21:00:00 │
    #   # │ 22    ┆ 2001-01-01 22:00:00 │
    #   # │ 23    ┆ 2001-01-01 23:00:00 │
    #   # │ 24    ┆ 2001-01-02 00:00:00 │
    #   # └───────┴─────────────────────┘
    #
    # @example Compute the rolling min with the temporal windows closed on the right (default)
    #   df_temporal.with_columns(
    #     rolling_row_min: Polars.col("index").rolling_min_by("date", "2h")
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬─────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_min │
    #   # │ ---   ┆ ---                 ┆ ---             │
    #   # │ u32   ┆ datetime[ns]        ┆ u32             │
    #   # ╞═══════╪═════════════════════╪═════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ 0               │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 0               │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 1               │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 2               │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 3               │
    #   # │ …     ┆ …                   ┆ …               │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 19              │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 20              │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 21              │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 22              │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 23              │
    #   # └───────┴─────────────────────┴─────────────────┘
    def rolling_min_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right"
    )
      window_size = _prepare_rolling_by_window_args(window_size)
      by = Utils.parse_into_expression(by)
      wrap_expr(
        _rbexpr.rolling_min_by(by, window_size, min_samples, closed)
      )
    end

    # Apply a rolling max based on another column.
    #
    # @param by [String]
    #   This column must be of dtype Datetime or Date.
    # @param window_size [String]
    #   The length of the window. Can be a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 calendar day)
    #   - 1w    (1 calendar week)
    #   - 1mo   (1 calendar month)
    #   - 1q    (1 calendar quarter)
    #   - 1y    (1 calendar year)
    #
    #   By "calendar day", we mean the corresponding time on the next day
    #   (which may not be 24 hours, due to daylight savings). Similarly for
    #   "calendar week", "calendar month", "calendar quarter", and
    #   "calendar year".
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    #
    # @return [Expr]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example Create a DataFrame with a datetime column and a row number column
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   df_temporal = Polars::DataFrame.new(
    #       {"date" => Polars.datetime_range(start, stop, "1h", eager: true)}
    #   ).with_row_index
    #   # =>
    #   # shape: (25, 2)
    #   # ┌───────┬─────────────────────┐
    #   # │ index ┆ date                │
    #   # │ ---   ┆ ---                 │
    #   # │ u32   ┆ datetime[ns]        │
    #   # ╞═══════╪═════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 │
    #   # │ 1     ┆ 2001-01-01 01:00:00 │
    #   # │ 2     ┆ 2001-01-01 02:00:00 │
    #   # │ 3     ┆ 2001-01-01 03:00:00 │
    #   # │ 4     ┆ 2001-01-01 04:00:00 │
    #   # │ …     ┆ …                   │
    #   # │ 20    ┆ 2001-01-01 20:00:00 │
    #   # │ 21    ┆ 2001-01-01 21:00:00 │
    #   # │ 22    ┆ 2001-01-01 22:00:00 │
    #   # │ 23    ┆ 2001-01-01 23:00:00 │
    #   # │ 24    ┆ 2001-01-02 00:00:00 │
    #   # └───────┴─────────────────────┘
    #
    # @example Compute the rolling max with the temporal windows closed on the right (default)
    #   df_temporal.with_columns(
    #     rolling_row_max: Polars.col("index").rolling_max_by("date", "2h")
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬─────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_max │
    #   # │ ---   ┆ ---                 ┆ ---             │
    #   # │ u32   ┆ datetime[ns]        ┆ u32             │
    #   # ╞═══════╪═════════════════════╪═════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ 0               │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 1               │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 2               │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 3               │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 4               │
    #   # │ …     ┆ …                   ┆ …               │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 20              │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 21              │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 22              │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 23              │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 24              │
    #   # └───────┴─────────────────────┴─────────────────┘
    #
    # @example Compute the rolling max with the closure of windows on both sides
    #   df_temporal.with_columns(
    #     rolling_row_max: Polars.col("index").rolling_max_by(
    #       "date", "2h", closed: "both"
    #     )
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬─────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_max │
    #   # │ ---   ┆ ---                 ┆ ---             │
    #   # │ u32   ┆ datetime[ns]        ┆ u32             │
    #   # ╞═══════╪═════════════════════╪═════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ 0               │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 1               │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 2               │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 3               │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 4               │
    #   # │ …     ┆ …                   ┆ …               │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 20              │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 21              │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 22              │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 23              │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 24              │
    #   # └───────┴─────────────────────┴─────────────────┘
    def rolling_max_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right"
    )
      window_size = _prepare_rolling_by_window_args(window_size)
      by = Utils.parse_into_expression(by)
      wrap_expr(
        _rbexpr.rolling_max_by(by, window_size, min_samples, closed)
      )
    end

    # Apply a rolling mean based on another column.
    #
    # @param by [String]
    #   This column must be of dtype Datetime or Date.
    # @param window_size [String]
    #   The length of the window. Can be a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 calendar day)
    #   - 1w    (1 calendar week)
    #   - 1mo   (1 calendar month)
    #   - 1q    (1 calendar quarter)
    #   - 1y    (1 calendar year)
    #
    #   By "calendar day", we mean the corresponding time on the next day
    #   (which may not be 24 hours, due to daylight savings). Similarly for
    #   "calendar week", "calendar month", "calendar quarter", and
    #   "calendar year".
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    #
    # @return [Expr]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example Create a DataFrame with a datetime column and a row number column
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   df_temporal = Polars::DataFrame.new(
    #       {"date" => Polars.datetime_range(start, stop, "1h", eager: true)}
    #   ).with_row_index
    #   # =>
    #   # shape: (25, 2)
    #   # ┌───────┬─────────────────────┐
    #   # │ index ┆ date                │
    #   # │ ---   ┆ ---                 │
    #   # │ u32   ┆ datetime[ns]        │
    #   # ╞═══════╪═════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 │
    #   # │ 1     ┆ 2001-01-01 01:00:00 │
    #   # │ 2     ┆ 2001-01-01 02:00:00 │
    #   # │ 3     ┆ 2001-01-01 03:00:00 │
    #   # │ 4     ┆ 2001-01-01 04:00:00 │
    #   # │ …     ┆ …                   │
    #   # │ 20    ┆ 2001-01-01 20:00:00 │
    #   # │ 21    ┆ 2001-01-01 21:00:00 │
    #   # │ 22    ┆ 2001-01-01 22:00:00 │
    #   # │ 23    ┆ 2001-01-01 23:00:00 │
    #   # │ 24    ┆ 2001-01-02 00:00:00 │
    #   # └───────┴─────────────────────┘
    #
    # @example Compute the rolling mean with the temporal windows closed on the right (default)
    #   df_temporal.with_columns(
    #     rolling_row_mean: Polars.col("index").rolling_mean_by(
    #       "date", "2h"
    #     )
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬──────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_mean │
    #   # │ ---   ┆ ---                 ┆ ---              │
    #   # │ u32   ┆ datetime[ns]        ┆ f64              │
    #   # ╞═══════╪═════════════════════╪══════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ 0.0              │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 0.5              │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 1.5              │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 2.5              │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 3.5              │
    #   # │ …     ┆ …                   ┆ …                │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 19.5             │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 20.5             │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 21.5             │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 22.5             │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 23.5             │
    #   # └───────┴─────────────────────┴──────────────────┘
    #
    # @example Compute the rolling mean with the closure of windows on both sides
    #   df_temporal.with_columns(
    #     rolling_row_mean: Polars.col("index").rolling_mean_by(
    #       "date", "2h", closed: "both"
    #     )
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬──────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_mean │
    #   # │ ---   ┆ ---                 ┆ ---              │
    #   # │ u32   ┆ datetime[ns]        ┆ f64              │
    #   # ╞═══════╪═════════════════════╪══════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ 0.0              │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 0.5              │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 1.0              │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 2.0              │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 3.0              │
    #   # │ …     ┆ …                   ┆ …                │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 19.0             │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 20.0             │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 21.0             │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 22.0             │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 23.0             │
    #   # └───────┴─────────────────────┴──────────────────┘
    def rolling_mean_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right"
    )
      window_size = _prepare_rolling_by_window_args(window_size)
      by = Utils.parse_into_expression(by)
      wrap_expr(
        _rbexpr.rolling_mean_by(
          by,
          window_size,
          min_samples,
          closed
        )
      )
    end

    # Apply a rolling sum based on another column.
    #
    # @param by [String]
    #   This column must of dtype `{Date, Datetime}`
    # @param window_size [String]
    #   The length of the window. Can be a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 calendar day)
    #   - 1w    (1 calendar week)
    #   - 1mo   (1 calendar month)
    #   - 1q    (1 calendar quarter)
    #   - 1y    (1 calendar year)
    #
    #   By "calendar day", we mean the corresponding time on the next day
    #   (which may not be 24 hours, due to daylight savings). Similarly for
    #   "calendar week", "calendar month", "calendar quarter", and
    #   "calendar year".
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    #
    # @return [Expr]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example Create a DataFrame with a datetime column and a row number column
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   df_temporal = Polars::DataFrame.new(
    #       {"date" => Polars.datetime_range(start, stop, "1h", eager: true)}
    #   ).with_row_index
    #   # =>
    #   # shape: (25, 2)
    #   # ┌───────┬─────────────────────┐
    #   # │ index ┆ date                │
    #   # │ ---   ┆ ---                 │
    #   # │ u32   ┆ datetime[ns]        │
    #   # ╞═══════╪═════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 │
    #   # │ 1     ┆ 2001-01-01 01:00:00 │
    #   # │ 2     ┆ 2001-01-01 02:00:00 │
    #   # │ 3     ┆ 2001-01-01 03:00:00 │
    #   # │ 4     ┆ 2001-01-01 04:00:00 │
    #   # │ …     ┆ …                   │
    #   # │ 20    ┆ 2001-01-01 20:00:00 │
    #   # │ 21    ┆ 2001-01-01 21:00:00 │
    #   # │ 22    ┆ 2001-01-01 22:00:00 │
    #   # │ 23    ┆ 2001-01-01 23:00:00 │
    #   # │ 24    ┆ 2001-01-02 00:00:00 │
    #   # └───────┴─────────────────────┘
    #
    # @example Compute the rolling sum with the temporal windows closed on the right (default)
    #   df_temporal.with_columns(
    #     rolling_row_sum: Polars.col("index").rolling_sum_by("date", "2h")
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬─────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_sum │
    #   # │ ---   ┆ ---                 ┆ ---             │
    #   # │ u32   ┆ datetime[ns]        ┆ u32             │
    #   # ╞═══════╪═════════════════════╪═════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ 0               │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 1               │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 3               │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 5               │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 7               │
    #   # │ …     ┆ …                   ┆ …               │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 39              │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 41              │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 43              │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 45              │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 47              │
    #   # └───────┴─────────────────────┴─────────────────┘
    #
    # @example Compute the rolling sum with the closure of windows on both sides
    #   df_temporal.with_columns(
    #     rolling_row_sum: Polars.col("index").rolling_sum_by(
    #       "date", "2h", closed: "both"
    #     )
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬─────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_sum │
    #   # │ ---   ┆ ---                 ┆ ---             │
    #   # │ u32   ┆ datetime[ns]        ┆ u32             │
    #   # ╞═══════╪═════════════════════╪═════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ 0               │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 1               │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 3               │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 6               │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 9               │
    #   # │ …     ┆ …                   ┆ …               │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 57              │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 60              │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 63              │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 66              │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 69              │
    #   # └───────┴─────────────────────┴─────────────────┘
    def rolling_sum_by(
      by,
      window_size,
      min_samples: 0,
      closed: "right"
    )
      window_size = _prepare_rolling_by_window_args(window_size)
      by = Utils.parse_into_expression(by)
      wrap_expr(
        _rbexpr.rolling_sum_by(by, window_size, min_samples, closed)
      )
    end

    # Compute a rolling standard deviation based on another column.
    #
    # @param by [String]
    #   This column must be of dtype Datetime or Date.
    # @param window_size [String]
    #   The length of the window. Can be a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 calendar day)
    #   - 1w    (1 calendar week)
    #   - 1mo   (1 calendar month)
    #   - 1q    (1 calendar quarter)
    #   - 1y    (1 calendar year)
    #
    #   By "calendar day", we mean the corresponding time on the next day
    #   (which may not be 24 hours, due to daylight savings). Similarly for
    #   "calendar week", "calendar month", "calendar quarter", and
    #   "calendar year".
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    # @param ddof [Integer]
    #   "Delta Degrees of Freedom": The divisor for a length N window is N - ddof
    #
    # @return [Expr]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example Create a DataFrame with a datetime column and a row number column
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   df_temporal = Polars::DataFrame.new(
    #       {"date" => Polars.datetime_range(start, stop, "1h", eager: true)}
    #   ).with_row_index
    #   # =>
    #   # shape: (25, 2)
    #   # ┌───────┬─────────────────────┐
    #   # │ index ┆ date                │
    #   # │ ---   ┆ ---                 │
    #   # │ u32   ┆ datetime[ns]        │
    #   # ╞═══════╪═════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 │
    #   # │ 1     ┆ 2001-01-01 01:00:00 │
    #   # │ 2     ┆ 2001-01-01 02:00:00 │
    #   # │ 3     ┆ 2001-01-01 03:00:00 │
    #   # │ 4     ┆ 2001-01-01 04:00:00 │
    #   # │ …     ┆ …                   │
    #   # │ 20    ┆ 2001-01-01 20:00:00 │
    #   # │ 21    ┆ 2001-01-01 21:00:00 │
    #   # │ 22    ┆ 2001-01-01 22:00:00 │
    #   # │ 23    ┆ 2001-01-01 23:00:00 │
    #   # │ 24    ┆ 2001-01-02 00:00:00 │
    #   # └───────┴─────────────────────┘
    #
    # @example Compute the rolling std with the temporal windows closed on the right (default)
    #   df_temporal.with_columns(
    #     rolling_row_std: Polars.col("index").rolling_std_by("date", "2h")
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬─────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_std │
    #   # │ ---   ┆ ---                 ┆ ---             │
    #   # │ u32   ┆ datetime[ns]        ┆ f64             │
    #   # ╞═══════╪═════════════════════╪═════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ null            │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 0.707107        │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 0.707107        │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 0.707107        │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 0.707107        │
    #   # │ …     ┆ …                   ┆ …               │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 0.707107        │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 0.707107        │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 0.707107        │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 0.707107        │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 0.707107        │
    #   # └───────┴─────────────────────┴─────────────────┘
    #
    # @example Compute the rolling std with the closure of windows on both sides
    #   df_temporal.with_columns(
    #     rolling_row_std: Polars.col("index").rolling_std_by(
    #       "date", "2h", closed: "both"
    #     )
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬─────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_std │
    #   # │ ---   ┆ ---                 ┆ ---             │
    #   # │ u32   ┆ datetime[ns]        ┆ f64             │
    #   # ╞═══════╪═════════════════════╪═════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ null            │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 0.707107        │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 1.0             │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 1.0             │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 1.0             │
    #   # │ …     ┆ …                   ┆ …               │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 1.0             │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 1.0             │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 1.0             │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 1.0             │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 1.0             │
    #   # └───────┴─────────────────────┴─────────────────┘
    def rolling_std_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right",
      ddof: 1
    )
      window_size = _prepare_rolling_by_window_args(window_size)
      by = Utils.parse_into_expression(by)
      wrap_expr(
        _rbexpr.rolling_std_by(
          by,
          window_size,
          min_samples,
          closed,
          ddof
        )
      )
    end

    # Compute a rolling variance based on another column.
    #
    # @param by [String]
    #   This column must be of dtype Datetime or Date.
    # @param window_size [String]
    #   The length of the window. Can be a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 calendar day)
    #   - 1w    (1 calendar week)
    #   - 1mo   (1 calendar month)
    #   - 1q    (1 calendar quarter)
    #   - 1y    (1 calendar year)
    #
    #   By "calendar day", we mean the corresponding time on the next day
    #   (which may not be 24 hours, due to daylight savings). Similarly for
    #   "calendar week", "calendar month", "calendar quarter", and
    #   "calendar year".
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    # @param ddof [Integer]
    #   "Delta Degrees of Freedom": The divisor for a length N window is N - ddof
    #
    # @return [Expr]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example Create a DataFrame with a datetime column and a row number column
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   df_temporal = Polars::DataFrame.new(
    #       {"date" => Polars.datetime_range(start, stop, "1h", eager: true)}
    #   ).with_row_index
    #   # =>
    #   # shape: (25, 2)
    #   # ┌───────┬─────────────────────┐
    #   # │ index ┆ date                │
    #   # │ ---   ┆ ---                 │
    #   # │ u32   ┆ datetime[ns]        │
    #   # ╞═══════╪═════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 │
    #   # │ 1     ┆ 2001-01-01 01:00:00 │
    #   # │ 2     ┆ 2001-01-01 02:00:00 │
    #   # │ 3     ┆ 2001-01-01 03:00:00 │
    #   # │ 4     ┆ 2001-01-01 04:00:00 │
    #   # │ …     ┆ …                   │
    #   # │ 20    ┆ 2001-01-01 20:00:00 │
    #   # │ 21    ┆ 2001-01-01 21:00:00 │
    #   # │ 22    ┆ 2001-01-01 22:00:00 │
    #   # │ 23    ┆ 2001-01-01 23:00:00 │
    #   # │ 24    ┆ 2001-01-02 00:00:00 │
    #   # └───────┴─────────────────────┘
    #
    # @example Compute the rolling var with the temporal windows closed on the right (default)
    #   df_temporal.with_columns(
    #     rolling_row_var: Polars.col("index").rolling_var_by("date", "2h")
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬─────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_var │
    #   # │ ---   ┆ ---                 ┆ ---             │
    #   # │ u32   ┆ datetime[ns]        ┆ f64             │
    #   # ╞═══════╪═════════════════════╪═════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ null            │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 0.5             │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 0.5             │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 0.5             │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 0.5             │
    #   # │ …     ┆ …                   ┆ …               │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 0.5             │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 0.5             │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 0.5             │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 0.5             │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 0.5             │
    #   # └───────┴─────────────────────┴─────────────────┘
    #
    # @example Compute the rolling var with the closure of windows on both sides
    #   df_temporal.with_columns(
    #     rolling_row_var: Polars.col("index").rolling_var_by(
    #       "date", "2h", closed: "both"
    #     )
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬─────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_var │
    #   # │ ---   ┆ ---                 ┆ ---             │
    #   # │ u32   ┆ datetime[ns]        ┆ f64             │
    #   # ╞═══════╪═════════════════════╪═════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ null            │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 0.5             │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 1.0             │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 1.0             │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 1.0             │
    #   # │ …     ┆ …                   ┆ …               │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 1.0             │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 1.0             │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 1.0             │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 1.0             │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 1.0             │
    #   # └───────┴─────────────────────┴─────────────────┘
    def rolling_var_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right",
      ddof: 1
    )
      window_size = _prepare_rolling_by_window_args(window_size)
      by = Utils.parse_into_expression(by)
      wrap_expr(
        _rbexpr.rolling_var_by(
          by,
          window_size,
          min_samples,
          closed,
          ddof
        )
      )
    end

    # Compute a rolling median based on another column.
    #
    # @param by [String]
    #     This column must be of dtype Datetime or Date.
    # @param window_size [String]
    #   The length of the window. Can be a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 calendar day)
    #   - 1w    (1 calendar week)
    #   - 1mo   (1 calendar month)
    #   - 1q    (1 calendar quarter)
    #   - 1y    (1 calendar year)
    #
    #   By "calendar day", we mean the corresponding time on the next day
    #   (which may not be 24 hours, due to daylight savings). Similarly for
    #   "calendar week", "calendar month", "calendar quarter", and
    #   "calendar year".
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    #
    # @return [Expr]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example Create a DataFrame with a datetime column and a row number column
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   df_temporal = Polars::DataFrame.new(
    #     {"date" => Polars.datetime_range(start, stop, "1h", eager: true)}
    #   ).with_row_index
    #   # =>
    #   # shape: (25, 2)
    #   # ┌───────┬─────────────────────┐
    #   # │ index ┆ date                │
    #   # │ ---   ┆ ---                 │
    #   # │ u32   ┆ datetime[ns]        │
    #   # ╞═══════╪═════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 │
    #   # │ 1     ┆ 2001-01-01 01:00:00 │
    #   # │ 2     ┆ 2001-01-01 02:00:00 │
    #   # │ 3     ┆ 2001-01-01 03:00:00 │
    #   # │ 4     ┆ 2001-01-01 04:00:00 │
    #   # │ …     ┆ …                   │
    #   # │ 20    ┆ 2001-01-01 20:00:00 │
    #   # │ 21    ┆ 2001-01-01 21:00:00 │
    #   # │ 22    ┆ 2001-01-01 22:00:00 │
    #   # │ 23    ┆ 2001-01-01 23:00:00 │
    #   # │ 24    ┆ 2001-01-02 00:00:00 │
    #   # └───────┴─────────────────────┘
    #
    # @example Compute the rolling median with the temporal windows closed on the right:
    #   df_temporal.with_columns(
    #     rolling_row_median: Polars.col("index").rolling_median_by(
    #       "date", "2h"
    #     )
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬────────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_median │
    #   # │ ---   ┆ ---                 ┆ ---                │
    #   # │ u32   ┆ datetime[ns]        ┆ f64                │
    #   # ╞═══════╪═════════════════════╪════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ 0.0                │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 0.5                │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 1.5                │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 2.5                │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 3.5                │
    #   # │ …     ┆ …                   ┆ …                  │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 19.5               │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 20.5               │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 21.5               │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 22.5               │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 23.5               │
    #   # └───────┴─────────────────────┴────────────────────┘
    def rolling_median_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right"
    )
      window_size = _prepare_rolling_by_window_args(window_size)
      by = Utils.parse_into_expression(by)
      wrap_expr(
        _rbexpr.rolling_median_by(by, window_size, min_samples, closed)
      )
    end

    # Compute a rolling quantile based on another column.
    #
    # @param by [String]
    #   This column must be of dtype Datetime or Date.
    # @param window_size  [String]
    #   The length of the window. Can be a dynamic
    #   temporal size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 calendar day)
    #   - 1w    (1 calendar week)
    #   - 1mo   (1 calendar month)
    #   - 1q    (1 calendar quarter)
    #   - 1y    (1 calendar year)
    #
    #   By "calendar day", we mean the corresponding time on the next day
    #   (which may not be 24 hours, due to daylight savings). Similarly for
    #   "calendar week", "calendar month", "calendar quarter", and
    #   "calendar year".
    # @param quantile [Float]
    #   Quantile between 0.0 and 1.0.
    # @param interpolation ['nearest', 'higher', 'lower', 'midpoint', 'linear']
    #   Interpolation method.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    #
    # @return [Expr]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example Create a DataFrame with a datetime column and a row number column
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   df_temporal = Polars::DataFrame.new(
    #       {"date" => Polars.datetime_range(start, stop, "1h", eager: true)}
    #   ).with_row_index
    #   # =>
    #   # shape: (25, 2)
    #   # ┌───────┬─────────────────────┐
    #   # │ index ┆ date                │
    #   # │ ---   ┆ ---                 │
    #   # │ u32   ┆ datetime[ns]        │
    #   # ╞═══════╪═════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 │
    #   # │ 1     ┆ 2001-01-01 01:00:00 │
    #   # │ 2     ┆ 2001-01-01 02:00:00 │
    #   # │ 3     ┆ 2001-01-01 03:00:00 │
    #   # │ 4     ┆ 2001-01-01 04:00:00 │
    #   # │ …     ┆ …                   │
    #   # │ 20    ┆ 2001-01-01 20:00:00 │
    #   # │ 21    ┆ 2001-01-01 21:00:00 │
    #   # │ 22    ┆ 2001-01-01 22:00:00 │
    #   # │ 23    ┆ 2001-01-01 23:00:00 │
    #   # │ 24    ┆ 2001-01-02 00:00:00 │
    #   # └───────┴─────────────────────┘
    #
    # @example Compute the rolling quantile with the temporal windows closed on the right:
    #   df_temporal.with_columns(
    #     rolling_row_quantile: Polars.col("index").rolling_quantile_by(
    #       "date", "2h", quantile: 0.3
    #     )
    #   )
    #   # =>
    #   # shape: (25, 3)
    #   # ┌───────┬─────────────────────┬──────────────────────┐
    #   # │ index ┆ date                ┆ rolling_row_quantile │
    #   # │ ---   ┆ ---                 ┆ ---                  │
    #   # │ u32   ┆ datetime[ns]        ┆ f64                  │
    #   # ╞═══════╪═════════════════════╪══════════════════════╡
    #   # │ 0     ┆ 2001-01-01 00:00:00 ┆ 0.0                  │
    #   # │ 1     ┆ 2001-01-01 01:00:00 ┆ 0.0                  │
    #   # │ 2     ┆ 2001-01-01 02:00:00 ┆ 1.0                  │
    #   # │ 3     ┆ 2001-01-01 03:00:00 ┆ 2.0                  │
    #   # │ 4     ┆ 2001-01-01 04:00:00 ┆ 3.0                  │
    #   # │ …     ┆ …                   ┆ …                    │
    #   # │ 20    ┆ 2001-01-01 20:00:00 ┆ 19.0                 │
    #   # │ 21    ┆ 2001-01-01 21:00:00 ┆ 20.0                 │
    #   # │ 22    ┆ 2001-01-01 22:00:00 ┆ 21.0                 │
    #   # │ 23    ┆ 2001-01-01 23:00:00 ┆ 22.0                 │
    #   # │ 24    ┆ 2001-01-02 00:00:00 ┆ 23.0                 │
    #   # └───────┴─────────────────────┴──────────────────────┘
    def rolling_quantile_by(
      by,
      window_size,
      quantile:,
      interpolation: "nearest",
      min_samples: 1,
      closed: "right"
    )
      window_size = _prepare_rolling_by_window_args(window_size)
      by = Utils.parse_into_expression(by)
      wrap_expr(
        _rbexpr.rolling_quantile_by(
          by,
          quantile,
          interpolation,
          window_size,
          min_samples,
          closed,
        )
      )
    end

    # Compute a rolling rank based on another column.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # Given a `by` column `<t_0, t_1, ..., t_n>`, then `closed: "right"`
    # (the default) means the windows will be:
    #
    #   - (t_0 - window_size, t_0]
    #   - (t_1 - window_size, t_1]
    #   - ...
    #   - (t_n - window_size, t_n]
    #
    # @param by [Expr]
    #   Should be `DateTime`, `Date`, `UInt64`, `UInt32`, `Int64`,
    #   or `Int32` data type (note that the integral ones require using `'i'`
    #   in `window size`).
    # @param window_size [String]
    #   The length of the window. Can be a dynamic
    #   temporal size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 calendar day)
    #   - 1w    (1 calendar week)
    #   - 1mo   (1 calendar month)
    #   - 1q    (1 calendar quarter)
    #   - 1y    (1 calendar year)
    #   - 1i    (1 index count)
    #
    #   By "calendar day", we mean the corresponding time on the next day
    #   (which may not be 24 hours, due to daylight savings). Similarly for
    #   "calendar week", "calendar month", "calendar quarter", and
    #   "calendar year".
    # @param method ['average', 'min', 'max', 'dense', 'random']
    #   The method used to assign ranks to tied elements.
    #   The following methods are available (default is 'average'):
    #
    #   - 'average' : The average of the ranks that would have been assigned to
    #     all the tied values is assigned to each value.
    #   - 'min' : The minimum of the ranks that would have been assigned to all
    #     the tied values is assigned to each value. (This is also referred to
    #     as "competition" ranking.)
    #   - 'max' : The maximum of the ranks that would have been assigned to all
    #     the tied values is assigned to each value.
    #   - 'dense' : Like 'min', but the rank of the next highest element is
    #     assigned the rank immediately after those assigned to the tied
    #     elements.
    #   - 'random' : Choose a random rank for each value in a tie.
    # @param seed [Integer]
    #   Random seed used when `method: 'random'`. If set to nil (default), a
    #   random seed is generated for each rolling rank operation.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    #
    # @return [Expr]
    def rolling_rank_by(
      by,
      window_size,
      method: "average",
      seed: nil,
      min_samples: 1,
      closed: "right"
    )
      window_size = _prepare_rolling_by_window_args(window_size)
      by_rbexpr = Utils.parse_into_expression(by)
      Utils.wrap_expr(
        _rbexpr.rolling_rank_by(
          by_rbexpr,
          window_size,
          method,
          seed,
          min_samples,
          closed
        )
      )
    end

    # Apply a rolling min (moving min) over the values in this array.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window. Can be a fixed integer size, or a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 day)
    #   - 1w    (1 week)
    #   - 1mo   (1 calendar month)
    #   - 1y    (1 calendar year)
    #   - 1i    (1 index count)
    #
    #   If a timedelta or the dynamic string language is used, the `by`
    #   and `closed` arguments must also be set.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` this method can cache the window size
    #   computation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"A" => [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]})
    #   df.select(
    #     [
    #       Polars.col("A").rolling_min(2)
    #     ]
    #   )
    #   # =>
    #   # shape: (6, 1)
    #   # ┌──────┐
    #   # │ A    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ 1.0  │
    #   # │ 2.0  │
    #   # │ 3.0  │
    #   # │ 4.0  │
    #   # │ 5.0  │
    #   # └──────┘
    def rolling_min(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      wrap_expr(
        _rbexpr.rolling_min(
          window_size, weights, min_samples, center
        )
      )
    end

    # Apply a rolling max (moving max) over the values in this array.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window. Can be a fixed integer size, or a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 day)
    #   - 1w    (1 week)
    #   - 1mo   (1 calendar month)
    #   - 1y    (1 calendar year)
    #   - 1i    (1 index count)
    #
    #   If a timedelta or the dynamic string language is used, the `by`
    #   and `closed` arguments must also be set.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` this method can cache the window size
    #   computation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"A" => [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]})
    #   df.select(
    #     [
    #       Polars.col("A").rolling_max(2)
    #     ]
    #   )
    #   # =>
    #   # shape: (6, 1)
    #   # ┌──────┐
    #   # │ A    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ 2.0  │
    #   # │ 3.0  │
    #   # │ 4.0  │
    #   # │ 5.0  │
    #   # │ 6.0  │
    #   # └──────┘
    def rolling_max(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      wrap_expr(
        _rbexpr.rolling_max(
          window_size, weights, min_samples, center
        )
      )
    end

    # Apply a rolling mean (moving mean) over the values in this array.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window. Can be a fixed integer size, or a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 day)
    #   - 1w    (1 week)
    #   - 1mo   (1 calendar month)
    #   - 1y    (1 calendar year)
    #   - 1i    (1 index count)
    #
    #   If a timedelta or the dynamic string language is used, the `by`
    #   and `closed` arguments must also be set.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` this method can cache the window size
    #   computation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"A" => [1.0, 8.0, 6.0, 2.0, 16.0, 10.0]})
    #   df.select(
    #     [
    #       Polars.col("A").rolling_mean(2)
    #     ]
    #   )
    #   # =>
    #   # shape: (6, 1)
    #   # ┌──────┐
    #   # │ A    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ 4.5  │
    #   # │ 7.0  │
    #   # │ 4.0  │
    #   # │ 9.0  │
    #   # │ 13.0 │
    #   # └──────┘
    def rolling_mean(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      wrap_expr(
        _rbexpr.rolling_mean(
          window_size, weights, min_samples, center
        )
      )
    end

    # Apply a rolling sum (moving sum) over the values in this array.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window. Can be a fixed integer size, or a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 day)
    #   - 1w    (1 week)
    #   - 1mo   (1 calendar month)
    #   - 1y    (1 calendar year)
    #   - 1i    (1 index count)
    #
    #   If a timedelta or the dynamic string language is used, the `by`
    #   and `closed` arguments must also be set.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` this method can cache the window size
    #   computation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"A" => [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]})
    #   df.select(
    #     [
    #       Polars.col("A").rolling_sum(2)
    #     ]
    #   )
    #   # =>
    #   # shape: (6, 1)
    #   # ┌──────┐
    #   # │ A    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ 3.0  │
    #   # │ 5.0  │
    #   # │ 7.0  │
    #   # │ 9.0  │
    #   # │ 11.0 │
    #   # └──────┘
    def rolling_sum(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      wrap_expr(
        _rbexpr.rolling_sum(
          window_size, weights, min_samples, center
        )
      )
    end

    # Compute a rolling standard deviation.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window. Can be a fixed integer size, or a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 day)
    #   - 1w    (1 week)
    #   - 1mo   (1 calendar month)
    #   - 1y    (1 calendar year)
    #   - 1i    (1 index count)
    #
    #   If a timedelta or the dynamic string language is used, the `by`
    #   and `closed` arguments must also be set.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    # @param ddof [Integer]
    #   "Delta Degrees of Freedom": The divisor for a length N window is N - ddof
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` this method can cache the window size
    #   computation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"A" => [1.0, 2.0, 3.0, 4.0, 6.0, 8.0]})
    #   df.select(
    #     [
    #       Polars.col("A").rolling_std(3)
    #     ]
    #   )
    #   # =>
    #   # shape: (6, 1)
    #   # ┌──────────┐
    #   # │ A        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ null     │
    #   # │ null     │
    #   # │ 1.0      │
    #   # │ 1.0      │
    #   # │ 1.527525 │
    #   # │ 2.0      │
    #   # └──────────┘
    def rolling_std(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false,
      ddof: 1
    )
      wrap_expr(
        _rbexpr.rolling_std(
          window_size, weights, min_samples, center, ddof
        )
      )
    end

    # Compute a rolling variance.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window. Can be a fixed integer size, or a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 day)
    #   - 1w    (1 week)
    #   - 1mo   (1 calendar month)
    #   - 1y    (1 calendar year)
    #   - 1i    (1 index count)
    #
    #   If a timedelta or the dynamic string language is used, the `by`
    #   and `closed` arguments must also be set.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    # @param ddof [Integer]
    #   "Delta Degrees of Freedom": The divisor for a length N window is N - ddof
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` this method can cache the window size
    #   computation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"A" => [1.0, 2.0, 3.0, 4.0, 6.0, 8.0]})
    #   df.select(
    #     [
    #       Polars.col("A").rolling_var(3)
    #     ]
    #   )
    #   # =>
    #   # shape: (6, 1)
    #   # ┌──────────┐
    #   # │ A        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ null     │
    #   # │ null     │
    #   # │ 1.0      │
    #   # │ 1.0      │
    #   # │ 2.333333 │
    #   # │ 4.0      │
    #   # └──────────┘
    def rolling_var(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false,
      ddof: 1
    )
      wrap_expr(
        _rbexpr.rolling_var(
          window_size, weights, min_samples, center, ddof
        )
      )
    end

    # Compute a rolling median.
    #
    # @param window_size [Integer]
    #   The length of the window. Can be a fixed integer size, or a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 day)
    #   - 1w    (1 week)
    #   - 1mo   (1 calendar month)
    #   - 1y    (1 calendar year)
    #   - 1i    (1 index count)
    #
    #   If a timedelta or the dynamic string language is used, the `by`
    #   and `closed` arguments must also be set.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` this method can cache the window size
    #   computation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"A" => [1.0, 2.0, 3.0, 4.0, 6.0, 8.0]})
    #   df.select(
    #     [
    #       Polars.col("A").rolling_median(3)
    #     ]
    #   )
    #   # =>
    #   # shape: (6, 1)
    #   # ┌──────┐
    #   # │ A    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ null │
    #   # │ 2.0  │
    #   # │ 3.0  │
    #   # │ 4.0  │
    #   # │ 6.0  │
    #   # └──────┘
    def rolling_median(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      wrap_expr(
        _rbexpr.rolling_median(
          window_size, weights, min_samples, center
        )
      )
    end

    # Compute a rolling quantile.
    #
    # @param quantile [Float]
    #   Quantile between 0.0 and 1.0.
    # @param interpolation ["nearest", "higher", "lower", "midpoint", "linear"]
    #   Interpolation method.
    # @param window_size [Integer]
    #   The length of the window. Can be a fixed integer size, or a dynamic temporal
    #   size indicated by a timedelta or the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 day)
    #   - 1w    (1 week)
    #   - 1mo   (1 calendar month)
    #   - 1y    (1 calendar year)
    #   - 1i    (1 index count)
    #
    #   If a timedelta or the dynamic string language is used, the `by`
    #   and `closed` arguments must also be set.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` this method can cache the window size
    #   computation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"A" => [1.0, 2.0, 3.0, 4.0, 6.0, 8.0]})
    #   df.select(
    #     [
    #       Polars.col("A").rolling_quantile(0.33, window_size: 3)
    #     ]
    #   )
    #   # =>
    #   # shape: (6, 1)
    #   # ┌──────┐
    #   # │ A    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ null │
    #   # │ 2.0  │
    #   # │ 3.0  │
    #   # │ 4.0  │
    #   # │ 6.0  │
    #   # └──────┘
    def rolling_quantile(
      quantile,
      interpolation: "nearest",
      window_size: 2,
      weights: nil,
      min_samples: nil,
      center: false
    )
      wrap_expr(
        _rbexpr.rolling_quantile(
          quantile, interpolation, window_size, weights, min_samples, center
        )
      )
    end

    # Compute a rolling rank.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # A window of length `window_size` will traverse the array. The values
    # that fill this window will be ranked according to the `method`
    # parameter. The resulting values will be the rank of the value that is
    # at the end of the sliding window.
    #
    # @param window_size [Integer]
    #   Integer size of the rolling window.
    # @param method ['average', 'min', 'max', 'dense', 'random']
    #   The method used to assign ranks to tied elements.
    #   The following methods are available (default is 'average'):
    #
    #   - 'average' : The average of the ranks that would have been assigned to
    #     all the tied values is assigned to each value.
    #   - 'min' : The minimum of the ranks that would have been assigned to all
    #     the tied values is assigned to each value. (This is also referred to
    #     as "competition" ranking.)
    #   - 'max' : The maximum of the ranks that would have been assigned to all
    #     the tied values is assigned to each value.
    #   - 'dense' : Like 'min', but the rank of the next highest element is
    #     assigned the rank immediately after those assigned to the tied
    #     elements.
    #   - 'random' : Choose a random rank for each value in a tie.
    # @param seed [Integer]
    #   Random seed used when `method: 'random'`. If set to nil (default), a
    #   random seed is generated for each rolling rank operation.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If set to `nil` (default), it will be set equal to `window_size`.
    # @param center [Boolean]
    #   Set the labels at the center of the window.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 4, 4, 1, 9]})
    #   df.select(Polars.col("a").rolling_rank(3, method: "average"))
    #   # =>
    #   # shape: (5, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ null │
    #   # │ 2.5  │
    #   # │ 1.0  │
    #   # │ 3.0  │
    #   # └──────┘
    def rolling_rank(
      window_size,
      method: "average",
      seed: nil,
      min_samples: nil,
      center: false
    )
      Utils.wrap_expr(
        _rbexpr.rolling_rank(
          window_size,
          method,
          seed,
          min_samples,
          center
        )
      )
    end

    # Compute a rolling skew.
    #
    # @param window_size [Integer]
    #   Integer size of the rolling window.
    # @param bias [Boolean]
    #   If false, the calculations are corrected for statistical bias.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If set to `nil` (default), it will be set equal to `window_size`.
    # @param center [Boolean]
    #   Set the labels at the center of the window.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 4, 2, 9]})
    #   df.select(Polars.col("a").rolling_skew(3))
    #   # =>
    #   # shape: (4, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ null     │
    #   # │ null     │
    #   # │ 0.381802 │
    #   # │ 0.47033  │
    #   # └──────────┘
    def rolling_skew(window_size, bias: true, min_samples: nil, center: false)
      wrap_expr(_rbexpr.rolling_skew(window_size, bias, min_samples, center))
    end

    # Compute a rolling kurtosis.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # The window at a given row will include the row itself, and the `window_size - 1`
    # elements before it.
    #
    # @param window_size [Integer]
    #   Integer size of the rolling window.
    # @param fisher [Boolean]
    #   If true, Fisher's definition is used (normal ==> 0.0). If false,
    #   Pearson's definition is used (normal ==> 3.0).
    # @param bias [Boolean]
    #   If false, the calculations are corrected for statistical bias.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If set to `nil` (default), it will be set equal to `window_size`.
    # @param center
    #   Set the labels at the center of the window.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 4, 2, 9]})
    #   df.select(Polars.col("a").rolling_kurtosis(3))
    #   # =>
    #   # shape: (4, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ null │
    #   # │ -1.5 │
    #   # │ -1.5 │
    #   # └──────┘
    def rolling_kurtosis(
      window_size,
      fisher: true,
      bias: true,
      min_samples: nil,
      center: false
    )
      wrap_expr(
        _rbexpr.rolling_kurtosis(
          window_size,
          fisher,
          bias,
          min_samples,
          center
        )
      )
    end

    # Compute a custom rolling window function.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # @param window_size [Integer]
    #   The length of the window in number of elements.
    # @param weights [Object]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If set to `nil` (default), it will be set equal to `window_size`.
    # @param center [Boolean]
    #   Set the labels at the center of the window.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [11.0, 2.0, 9.0, Float::NAN, 8.0]})
    #   df.select(Polars.col("a").rolling_map(3) { |v| v.drop_nans.sum })
    #   # =>
    #   # shape: (5, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ null │
    #   # │ 22.0 │
    #   # │ 11.0 │
    #   # │ 17.0 │
    #   # └──────┘
    def rolling_map(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false,
      &function
    )
      if min_samples.nil?
        min_samples = window_size
      end

      _wrap = lambda do |rbs|
        s = Utils.wrap_s(rbs)
        rv = function.(s)
        if rv.is_a?(Series)
          rv._s
        else
          Series.new([rv])._s
        end
      end

      wrap_expr(
        _rbexpr.rolling_map(_wrap, window_size, weights, min_samples, center)
      )
    end

    # Compute absolute values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "A" => [-1.0, 0.0, 1.0, 2.0]
    #     }
    #   )
    #   df.select(Polars.col("A").abs)
    #   # =>
    #   # shape: (4, 1)
    #   # ┌─────┐
    #   # │ A   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 1.0 │
    #   # │ 0.0 │
    #   # │ 1.0 │
    #   # │ 2.0 │
    #   # └─────┘
    def abs
      wrap_expr(_rbexpr.abs)
    end

    # Assign ranks to data, dealing with ties appropriately.
    #
    # @param method ["average", "min", "max", "dense", "ordinal", "random"]
    #   The method used to assign ranks to tied elements.
    #   The following methods are available:
    #
    #   - 'average' : The average of the ranks that would have been assigned to
    #     all the tied values is assigned to each value.
    #   - 'min' : The minimum of the ranks that would have been assigned to all
    #     the tied values is assigned to each value. (This is also referred to
    #     as "competition" ranking.)
    #   - 'max' : The maximum of the ranks that would have been assigned to all
    #     the tied values is assigned to each value.
    #   - 'dense' : Like 'min', but the rank of the next highest element is
    #     assigned the rank immediately after those assigned to the tied
    #     elements.
    #   - 'ordinal' : All values are given a distinct rank, corresponding to
    #     the order that the values occur in the Series.
    #   - 'random' : Like 'ordinal', but the rank for ties is not dependent
    #     on the order that the values occur in the Series.
    # @param descending [Boolean]
    #   Reverse the operation.
    # @param seed [Integer]
    #   If `method: "random"`, use this as seed.
    #
    # @return [Expr]
    #
    # @example The 'average' method:
    #   df = Polars::DataFrame.new({"a" => [3, 6, 1, 1, 6]})
    #   df.select(Polars.col("a").rank)
    #   # =>
    #   # shape: (5, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 3.0 │
    #   # │ 4.5 │
    #   # │ 1.5 │
    #   # │ 1.5 │
    #   # │ 4.5 │
    #   # └─────┘
    #
    # @example The 'ordinal' method:
    #   df = Polars::DataFrame.new({"a" => [3, 6, 1, 1, 6]})
    #   df.select(Polars.col("a").rank(method: "ordinal"))
    #   # =>
    #   # shape: (5, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 3   │
    #   # │ 4   │
    #   # │ 1   │
    #   # │ 2   │
    #   # │ 5   │
    #   # └─────┘
    def rank(method: "average", descending: false, seed: nil)
      wrap_expr(_rbexpr.rank(method, descending, seed))
    end

    # Calculate the n-th discrete difference.
    #
    # @param n [Integer]
    #   Number of slots to shift.
    # @param null_behavior ["ignore", "drop"]
    #   How to handle null values.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [20, 10, 30]
    #     }
    #   )
    #   df.select(Polars.col("a").diff)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ i64  │
    #   # ╞══════╡
    #   # │ null │
    #   # │ -10  │
    #   # │ 20   │
    #   # └──────┘
    def diff(n: 1, null_behavior: "ignore")
      n = Utils.parse_into_expression(n)
      wrap_expr(_rbexpr.diff(n, null_behavior))
    end

    # Computes percentage change between values.
    #
    # Percentage change (as fraction) between current element and most-recent
    # non-null element at least `n` period(s) before the current element.
    #
    # Computes the change from the previous row by default.
    #
    # @param n [Integer]
    #   Periods to shift for forming percent change.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [10, 11, 12, nil, 12]
    #     }
    #   )
    #   df.with_columns(Polars.col("a").pct_change.alias("pct_change"))
    #   # =>
    #   # shape: (5, 2)
    #   # ┌──────┬────────────┐
    #   # │ a    ┆ pct_change │
    #   # │ ---  ┆ ---        │
    #   # │ i64  ┆ f64        │
    #   # ╞══════╪════════════╡
    #   # │ 10   ┆ null       │
    #   # │ 11   ┆ 0.1        │
    #   # │ 12   ┆ 0.090909   │
    #   # │ null ┆ null       │
    #   # │ 12   ┆ null       │
    #   # └──────┴────────────┘
    def pct_change(n: 1)
      n = Utils.parse_into_expression(n)
      wrap_expr(_rbexpr.pct_change(n))
    end

    # Compute the sample skewness of a data set.
    #
    # For normally distributed data, the skewness should be about zero. For
    # unimodal continuous distributions, a skewness value greater than zero means
    # that there is more weight in the right tail of the distribution. The
    # function `skewtest` can be used to determine if the skewness value
    # is close enough to zero, statistically speaking.
    #
    # @param bias [Boolean]
    #   If false, the calculations are corrected for statistical bias.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 2, 1]})
    #   df.select(Polars.col("a").skew)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 0.343622 │
    #   # └──────────┘
    def skew(bias: true)
      wrap_expr(_rbexpr.skew(bias))
    end

    # Compute the kurtosis (Fisher or Pearson) of a dataset.
    #
    # Kurtosis is the fourth central moment divided by the square of the
    # variance. If Fisher's definition is used, then 3.0 is subtracted from
    # the result to give 0.0 for a normal distribution.
    # If bias is false then the kurtosis is calculated using k statistics to
    # eliminate bias coming from biased moment estimators
    #
    # @param fisher [Boolean]
    #   If true, Fisher's definition is used (normal ==> 0.0). If false,
    #   Pearson's definition is used (normal ==> 3.0).
    # @param bias [Boolean]
    #   If false, the calculations are corrected for statistical bias.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 2, 1]})
    #   df.select(Polars.col("a").kurtosis)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌───────────┐
    #   # │ a         │
    #   # │ ---       │
    #   # │ f64       │
    #   # ╞═══════════╡
    #   # │ -1.153061 │
    #   # └───────────┘
    def kurtosis(fisher: true, bias: true)
      wrap_expr(_rbexpr.kurtosis(fisher, bias))
    end

    # Set values outside the given boundaries to the boundary value.
    #
    # Only works for numeric and temporal columns. If you want to clip other data
    # types, consider writing a `when-then-otherwise` expression.
    #
    # @param lower_bound [Numeric]
    #   Minimum value.
    # @param upper_bound [Numeric]
    #   Maximum value.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"foo" => [-50, 5, nil, 50]})
    #   df.with_columns(Polars.col("foo").clip(1, 10).alias("foo_clipped"))
    #   # =>
    #   # shape: (4, 2)
    #   # ┌──────┬─────────────┐
    #   # │ foo  ┆ foo_clipped │
    #   # │ ---  ┆ ---         │
    #   # │ i64  ┆ i64         │
    #   # ╞══════╪═════════════╡
    #   # │ -50  ┆ 1           │
    #   # │ 5    ┆ 5           │
    #   # │ null ┆ null        │
    #   # │ 50   ┆ 10          │
    #   # └──────┴─────────────┘
    def clip(lower_bound = nil, upper_bound = nil)
      if !lower_bound.nil?
        lower_bound = Utils.parse_into_expression(lower_bound)
      end
      if !upper_bound.nil?
        upper_bound = Utils.parse_into_expression(upper_bound)
      end
      wrap_expr(_rbexpr.clip(lower_bound, upper_bound))
    end

    # Calculate the lower bound.
    #
    # Returns a unit Series with the lowest value possible for the dtype of this
    # expression.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 2, 1]})
    #   df.select(Polars.col("a").lower_bound)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────────────────┐
    #   # │ a                    │
    #   # │ ---                  │
    #   # │ i64                  │
    #   # ╞══════════════════════╡
    #   # │ -9223372036854775808 │
    #   # └──────────────────────┘
    def lower_bound
      wrap_expr(_rbexpr.lower_bound)
    end

    # Calculate the upper bound.
    #
    # Returns a unit Series with the highest value possible for the dtype of this
    # expression.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3, 2, 1]})
    #   df.select(Polars.col("a").upper_bound)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────────────────────┐
    #   # │ a                   │
    #   # │ ---                 │
    #   # │ i64                 │
    #   # ╞═════════════════════╡
    #   # │ 9223372036854775807 │
    #   # └─────────────────────┘
    def upper_bound
      wrap_expr(_rbexpr.upper_bound)
    end

    # Compute the element-wise indication of the sign.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-9.0, -0.0, 0.0, 4.0, nil]})
    #   df.select(Polars.col("a").sign)
    #   # =>
    #   # shape: (5, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ -1.0 │
    #   # │ -0.0 │
    #   # │ 0.0  │
    #   # │ 1.0  │
    #   # │ null │
    #   # └──────┘
    def sign
      wrap_expr(_rbexpr.sign)
    end

    # Compute the element-wise value for the sine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0.0]})
    #   df.select(Polars.col("a").sin)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 0.0 │
    #   # └─────┘
    def sin
      wrap_expr(_rbexpr.sin)
    end

    # Compute the element-wise value for the cosine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0.0]})
    #   df.select(Polars.col("a").cos)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 1.0 │
    #   # └─────┘
    def cos
      wrap_expr(_rbexpr.cos)
    end

    # Compute the element-wise value for the tangent.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").tan)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.557408 │
    #   # └──────────┘
    def tan
      wrap_expr(_rbexpr.tan)
    end

    # Compute the element-wise value for the cotangent.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").cot.round(2))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ 0.64 │
    #   # └──────┘
    def cot
      wrap_expr(_rbexpr.cot)
    end

    # Compute the element-wise value for the inverse sine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").arcsin)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.570796 │
    #   # └──────────┘
    def arcsin
      wrap_expr(_rbexpr.arcsin)
    end

    # Compute the element-wise value for the inverse cosine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [0.0]})
    #   df.select(Polars.col("a").arccos)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.570796 │
    #   # └──────────┘
    def arccos
      wrap_expr(_rbexpr.arccos)
    end

    # Compute the element-wise value for the inverse tangent.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").arctan)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 0.785398 │
    #   # └──────────┘
    def arctan
      wrap_expr(_rbexpr.arctan)
    end

    # Compute the element-wise value for the hyperbolic sine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").sinh)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.175201 │
    #   # └──────────┘
    def sinh
      wrap_expr(_rbexpr.sinh)
    end

    # Compute the element-wise value for the hyperbolic cosine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").cosh)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.543081 │
    #   # └──────────┘
    def cosh
      wrap_expr(_rbexpr.cosh)
    end

    # Compute the element-wise value for the hyperbolic tangent.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").tanh)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 0.761594 │
    #   # └──────────┘
    def tanh
      wrap_expr(_rbexpr.tanh)
    end

    # Compute the element-wise value for the inverse hyperbolic sine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").arcsinh)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 0.881374 │
    #   # └──────────┘
    def arcsinh
      wrap_expr(_rbexpr.arcsinh)
    end

    # Compute the element-wise value for the inverse hyperbolic cosine.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").arccosh)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 0.0 │
    #   # └─────┘
    def arccosh
      wrap_expr(_rbexpr.arccosh)
    end

    # Compute the element-wise value for the inverse hyperbolic tangent.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1.0]})
    #   df.select(Polars.col("a").arctanh)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ inf │
    #   # └─────┘
    def arctanh
      wrap_expr(_rbexpr.arctanh)
    end

    # Convert from radians to degrees.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => (-4...5).map { |x| x * Math::PI }})
    #   df.select(Polars.col("a").degrees)
    #   # =>
    #   # shape: (9, 1)
    #   # ┌────────┐
    #   # │ a      │
    #   # │ ---    │
    #   # │ f64    │
    #   # ╞════════╡
    #   # │ -720.0 │
    #   # │ -540.0 │
    #   # │ -360.0 │
    #   # │ -180.0 │
    #   # │ 0.0    │
    #   # │ 180.0  │
    #   # │ 360.0  │
    #   # │ 540.0  │
    #   # │ 720.0  │
    #   # └────────┘
    def degrees
      wrap_expr(_rbexpr.degrees)
    end

    # Convert from degrees to radians.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [-720, -540, -360, -180, 0, 180, 360, 540, 720]})
    #   df.select(Polars.col("a").radians)
    #   # =>
    #   # shape: (9, 1)
    #   # ┌────────────┐
    #   # │ a          │
    #   # │ ---        │
    #   # │ f64        │
    #   # ╞════════════╡
    #   # │ -12.566371 │
    #   # │ -9.424778  │
    #   # │ -6.283185  │
    #   # │ -3.141593  │
    #   # │ 0.0        │
    #   # │ 3.141593   │
    #   # │ 6.283185   │
    #   # │ 9.424778   │
    #   # │ 12.566371  │
    #   # └────────────┘
    def radians
      wrap_expr(_rbexpr.radians)
    end

    # Reshape this Expr to a flat Series or a Series of Lists.
    #
    # @param dimensions [Array]
    #   Tuple of the dimension sizes. If a -1 is used in any of the dimensions, that
    #   dimension is inferred.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"foo" => [1, 2, 3, 4, 5, 6, 7, 8, 9]})
    #   square = df.select(Polars.col("foo").reshape([3, 3]))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌───────────────┐
    #   # │ foo           │
    #   # │ ---           │
    #   # │ array[i64, 3] │
    #   # ╞═══════════════╡
    #   # │ [1, 2, 3]     │
    #   # │ [4, 5, 6]     │
    #   # │ [7, 8, 9]     │
    #   # └───────────────┘
    #
    # @example
    #   square.select(Polars.col("foo").reshape([9]))
    #   # =>
    #   # shape: (9, 1)
    #   # ┌─────┐
    #   # │ foo │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # │ 2   │
    #   # │ 3   │
    #   # │ 4   │
    #   # │ 5   │
    #   # │ 6   │
    #   # │ 7   │
    #   # │ 8   │
    #   # │ 9   │
    #   # └─────┘
    def reshape(dimensions)
      wrap_expr(_rbexpr.reshape(dimensions))
    end

    # Shuffle the contents of this expr.
    #
    # @param seed [Integer]
    #   Seed for the random number generator. If set to nil (default), a random
    #   seed is generated using the `random` module.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").shuffle(seed: 1))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 2   │
    #   # │ 3   │
    #   # │ 1   │
    #   # └─────┘
    def shuffle(seed: nil)
      if seed.nil?
        seed = rand(10000)
      end
      wrap_expr(_rbexpr.shuffle(seed))
    end

    # Sample from this expression.
    #
    # @param fraction [Float]
    #   Fraction of items to return. Cannot be used with `n`.
    # @param with_replacement [Boolean]
    #   Allow values to be sampled more than once.
    # @param shuffle [Boolean]
    #   Shuffle the order of sampled data points.
    # @param seed [Integer]
    #   Seed for the random number generator. If set to nil (default), a random
    #   seed is used.
    # @param n [Integer]
    #   Number of items to return. Cannot be used with `fraction`.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").sample(fraction: 1.0, with_replacement: true, seed: 1))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 3   │
    #   # │ 3   │
    #   # │ 1   │
    #   # └─────┘
    def sample(
      fraction: nil,
      with_replacement: false,
      shuffle: nil,
      seed: nil,
      n: nil
    )
      if !n.nil? && !fraction.nil?
        raise ArgumentError, "cannot specify both `n` and `fraction`"
      end

      if !n.nil? && fraction.nil?
        n = Utils.parse_into_expression(n)
        return wrap_expr(_rbexpr.sample_n(n, with_replacement, shuffle, seed))
      end

      if fraction.nil?
        fraction = 1.0
      end
      fraction = Utils.parse_into_expression(fraction)
      wrap_expr(
        _rbexpr.sample_frac(fraction, with_replacement, shuffle, seed)
      )
    end

    # Exponentially-weighted moving average.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").ewm_mean(com: 1))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.0      │
    #   # │ 1.666667 │
    #   # │ 2.428571 │
    #   # └──────────┘
    def ewm_mean(
      com: nil,
      span: nil,
      half_life: nil,
      alpha: nil,
      adjust: true,
      min_samples: 1,
      ignore_nulls: false
    )
      alpha = _prepare_alpha(com, span, half_life, alpha)
      wrap_expr(_rbexpr.ewm_mean(alpha, adjust, min_samples, ignore_nulls))
    end

    # Compute exponentially-weighted moving sum.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").ewm_sum(alpha: 0.5))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────┐
    #   # │ a    │
    #   # │ ---  │
    #   # │ f64  │
    #   # ╞══════╡
    #   # │ 1.0  │
    #   # │ 2.5  │
    #   # │ 4.25 │
    #   # └──────┘
    def ewm_sum(
      com: nil,
      span: nil,
      half_life: nil,
      alpha: nil,
      min_samples: 1,
      ignore_nulls: false
    )
      alpha = _prepare_alpha(com, span, half_life, alpha)
      wrap_expr(_rbexpr.ewm_sum(alpha, min_samples, ignore_nulls))
    end

    # Compute time-based exponentially weighted moving average.
    #
    # @param by [Object]
    #   Times to calculate average by. Should be `DateTime`, `Date`, `UInt64`,
    #   `UInt32`, `Int64`, or `Int32` data type.
    # @param half_life [Object]
    #   Unit over which observation decays to half its value.
    #
    #   Can be created either from a timedelta, or
    #   by using the following string language:
    #
    #   - 1ns   (1 nanosecond)
    #   - 1us   (1 microsecond)
    #   - 1ms   (1 millisecond)
    #   - 1s    (1 second)
    #   - 1m    (1 minute)
    #   - 1h    (1 hour)
    #   - 1d    (1 day)
    #   - 1w    (1 week)
    #   - 1i    (1 index count)
    #
    #   Or combine them:
    #   "3d12h4m25s" # 3 days, 12 hours, 4 minutes, and 25 seconds
    #
    #   Note that `half_life` is treated as a constant duration - calendar
    #   durations such as months (or even days in the time-zone-aware case)
    #   are not supported, please express your duration in an approximately
    #   equivalent number of hours (e.g. '370h' instead of '1mo').
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "values": [0, 1, 2, nil, 4],
    #       "times": [
    #           Date.new(2020, 1, 1),
    #           Date.new(2020, 1, 3),
    #           Date.new(2020, 1, 10),
    #           Date.new(2020, 1, 15),
    #           Date.new(2020, 1, 17)
    #       ]
    #     }
    #   ).sort("times")
    #   df.with_columns(
    #     result: Polars.col("values").ewm_mean_by("times", half_life: "4d")
    #   )
    #   # =>
    #   # shape: (5, 3)
    #   # ┌────────┬────────────┬──────────┐
    #   # │ values ┆ times      ┆ result   │
    #   # │ ---    ┆ ---        ┆ ---      │
    #   # │ i64    ┆ date       ┆ f64      │
    #   # ╞════════╪════════════╪══════════╡
    #   # │ 0      ┆ 2020-01-01 ┆ 0.0      │
    #   # │ 1      ┆ 2020-01-03 ┆ 0.292893 │
    #   # │ 2      ┆ 2020-01-10 ┆ 1.492474 │
    #   # │ null   ┆ 2020-01-15 ┆ null     │
    #   # │ 4      ┆ 2020-01-17 ┆ 3.254508 │
    #   # └────────┴────────────┴──────────┘
    def ewm_mean_by(
      by,
      half_life:
    )
      by = Utils.parse_into_expression(by)
      half_life = Utils.parse_as_duration_string(half_life)
      wrap_expr(_rbexpr.ewm_mean_by(by, half_life))
    end

    # Compute time-based exponentially-weighted moving sum.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # @param by [Object]
    #   Column to use as reference for the time decay.
    # @param half_life [Object]
    #   Half-life of the exponential decay.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "values" => [1, 2, 3, 4, 5],
    #       "times" => [0, 1, 2, 5, 6]
    #     }
    #   )
    #   df.select(
    #     Polars.col("values").ewm_sum_by("times", half_life: "1i"),
    #   )
    #   # =>
    #   # shape: (5, 1)
    #   # ┌──────────┐
    #   # │ values   │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.0      │
    #   # │ 2.5      │
    #   # │ 4.25     │
    #   # │ 4.53125  │
    #   # │ 7.265625 │
    #   # └──────────┘
    def ewm_sum_by(
      by,
      half_life:
    )
      by_rbexpr = Utils.parse_into_expression(by)
      half_life = Utils.parse_as_duration_string(half_life)
      wrap_expr(_rbexpr.ewm_sum_by(by_rbexpr, half_life))
    end

    # Exponentially-weighted moving standard deviation.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").ewm_std(com: 1))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ null     │
    #   # │ 0.707107 │
    #   # │ 0.963624 │
    #   # └──────────┘
    def ewm_std(
      com: nil,
      span: nil,
      half_life: nil,
      alpha: nil,
      adjust: true,
      bias: false,
      min_samples: 1,
      ignore_nulls: false
    )
      alpha = _prepare_alpha(com, span, half_life, alpha)
      wrap_expr(_rbexpr.ewm_std(alpha, adjust, bias, min_samples, ignore_nulls))
    end

    # Exponentially-weighted moving variance.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").ewm_var(com: 1))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ null     │
    #   # │ 0.5      │
    #   # │ 0.928571 │
    #   # └──────────┘
    def ewm_var(
      com: nil,
      span: nil,
      half_life: nil,
      alpha: nil,
      adjust: true,
      bias: false,
      min_samples: 1,
      ignore_nulls: false
    )
      alpha = _prepare_alpha(com, span, half_life, alpha)
      wrap_expr(_rbexpr.ewm_var(alpha, adjust, bias, min_samples, ignore_nulls))
    end

    # Extend the Series with given number of values.
    #
    # @param value [Object]
    #   The value to extend the Series with. This value may be nil to fill with
    #   nulls.
    # @param n [Integer]
    #   The number of values to extend.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"values" => [1, 2, 3]})
    #   df.select(Polars.col("values").extend_constant(99, 2))
    #   # =>
    #   # shape: (5, 1)
    #   # ┌────────┐
    #   # │ values │
    #   # │ ---    │
    #   # │ i64    │
    #   # ╞════════╡
    #   # │ 1      │
    #   # │ 2      │
    #   # │ 3      │
    #   # │ 99     │
    #   # │ 99     │
    #   # └────────┘
    def extend_constant(value, n)
      value = Utils.parse_into_expression(value, str_as_lit: true)
      n = Utils.parse_into_expression(n)
      wrap_expr(_rbexpr.extend_constant(value, n))
    end

    # Count all unique values and create a struct mapping value to count.
    #
    # @param sort [Boolean]
    #   Sort the output by count in descending order.
    #   If set to `false` (default), the order of the output is random.
    # @param parallel [Boolean]
    #   Execute the computation in parallel.
    # @param name [String]
    #   Give the resulting count column a specific name;
    #   if `normalize` is true defaults to "count",
    #   otherwise defaults to "proportion".
    # @param normalize [Boolean]
    #   If true gives relative frequencies of the unique values
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "id" => ["a", "b", "b", "c", "c", "c"]
    #     }
    #   )
    #   df.select(
    #     [
    #       Polars.col("id").value_counts(sort: true),
    #     ]
    #   )
    #   # =>
    #   # shape: (3, 1)
    #   # ┌───────────┐
    #   # │ id        │
    #   # │ ---       │
    #   # │ struct[2] │
    #   # ╞═══════════╡
    #   # │ {"c",3}   │
    #   # │ {"b",2}   │
    #   # │ {"a",1}   │
    #   # └───────────┘
    def value_counts(
      sort: false,
      parallel: false,
      name: nil,
      normalize: false
    )
      if name.nil?
        if normalize
          name = "proportion"
        else
          name = "count"
        end
      end
      wrap_expr(
        _rbexpr.value_counts(sort, parallel, name, normalize)
      )
    end

    # Return a count of the unique values in the order of appearance.
    #
    # This method differs from `value_counts` in that it does not return the
    # values, only the counts and might be faster
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "id" => ["a", "b", "b", "c", "c", "c"]
    #     }
    #   )
    #   df.select(
    #     [
    #       Polars.col("id").unique_counts
    #     ]
    #   )
    #   # =>
    #   # shape: (3, 1)
    #   # ┌─────┐
    #   # │ id  │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 1   │
    #   # │ 2   │
    #   # │ 3   │
    #   # └─────┘
    def unique_counts
      wrap_expr(_rbexpr.unique_counts)
    end

    # Compute the logarithm to a given base.
    #
    # @param base [Float]
    #   Given base, defaults to `e`.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").log(2))
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 0.0      │
    #   # │ 1.0      │
    #   # │ 1.584963 │
    #   # └──────────┘
    def log(base = Math::E)
      base_rbexpr = Utils.parse_into_expression(base)
      wrap_expr(_rbexpr.log(base_rbexpr))
    end

    # Compute the natural logarithm of each element plus one.
    #
    # This computes `log(1 + x)` but is more numerically stable for `x` close to zero.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").log1p)
    #   # =>
    #   # shape: (3, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 0.693147 │
    #   # │ 1.098612 │
    #   # │ 1.386294 │
    #   # └──────────┘
    def log1p
      wrap_expr(_rbexpr.log1p)
    end

    # Compute `x * log(y)` to a given base, where `x` is this expression.
    #
    # The result is 0 where `x` is 0, unless `y` is NaN, so `0 * log(0)` is 0.
    #
    # @param y [Object]
    #   The expression to take the logarithm of. Accepts expression input;
    #   strings are parsed as column names.
    # @param base [Float]
    #   Given base, defaults to `e`
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"x" => [0, 1, 2, 3], "y" => [0, 2, 4, 8]})
    #   df.select(Polars.col("x").x_log_y("y", base: 2))
    #   # =>
    #   # shape: (4, 1)
    #   # ┌─────┐
    #   # │ x   │
    #   # │ --- │
    #   # │ f64 │
    #   # ╞═════╡
    #   # │ 0.0 │
    #   # │ 1.0 │
    #   # │ 4.0 │
    #   # │ 9.0 │
    #   # └─────┘
    def x_log_y(y, base: Math::E)
      y_rbexpr = Utils.parse_into_expression(y)
      wrap_expr(_rbexpr.x_log_y(y_rbexpr, base))
    end

    # Computes the entropy.
    #
    # Uses the formula `-sum(pk * log(pk)` where `pk` are discrete probabilities.
    #
    # @param base [Float]
    #   Given base, defaults to `2`.
    # @param normalize [Boolean]
    #   Normalize pk if it doesn't sum to 1.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 2, 3]})
    #   df.select(Polars.col("a").entropy(base: 2))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌──────────┐
    #   # │ a        │
    #   # │ ---      │
    #   # │ f64      │
    #   # ╞══════════╡
    #   # │ 1.459148 │
    #   # └──────────┘
    #
    # @example
    #   df.select(Polars.col("a").entropy(base: 2, normalize: false))
    #   # =>
    #   # shape: (1, 1)
    #   # ┌───────────┐
    #   # │ a         │
    #   # │ ---       │
    #   # │ f64       │
    #   # ╞═══════════╡
    #   # │ -6.754888 │
    #   # └───────────┘
    def entropy(base: Math::E, normalize: true)
      wrap_expr(_rbexpr.entropy(base, normalize))
    end

    # Run an expression over a sliding window that increases `1` slot every iteration.
    #
    # @param expr [Expr]
    #   Expression to evaluate
    # @param min_samples [Integer]
    #   Number of valid values there should be in the window before the expression
    #   is evaluated. valid values = `length - null_count`
    #
    # @return [Expr]
    #
    # @note
    #   This functionality is experimental and may change without it being considered a
    #   breaking change.
    #
    # @note
    #   This can be really slow as it can have `O(n^2)` complexity. Don't use this
    #   for operations that visit all elements.
    #
    # @example
    #   df = Polars::DataFrame.new({"values" => [1, 2, 3, 4, 5]})
    #   df.select(
    #     [
    #       Polars.col("values").cumulative_eval(
    #         Polars.element.first - Polars.element.last ** 2
    #       )
    #     ]
    #   )
    #   # =>
    #   # shape: (5, 1)
    #   # ┌────────┐
    #   # │ values │
    #   # │ ---    │
    #   # │ i64    │
    #   # ╞════════╡
    #   # │ 0      │
    #   # │ -3     │
    #   # │ -8     │
    #   # │ -15    │
    #   # │ -24    │
    #   # └────────┘
    def cumulative_eval(expr, min_samples: 1)
      wrap_expr(
        _rbexpr.cumulative_eval(expr._rbexpr, min_samples)
      )
    end

    # Flags the expression as 'sorted'.
    #
    # Enables downstream code to user fast paths for sorted arrays.
    #
    # @param descending [Boolean]
    #   Whether the `Series` order is descending.
    # @param nulls_last [Boolean]
    #   Whether the nulls are at the end.
    #
    # @return [Expr]
    #
    # @note
    #   This can lead to incorrect results if this `Series` is not sorted!!
    #   Use with care!
    #
    # @example
    #   df = Polars::DataFrame.new({"values" => [1, 2, 3]})
    #   df.select(Polars.col("values").set_sorted.max)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌────────┐
    #   # │ values │
    #   # │ ---    │
    #   # │ i64    │
    #   # ╞════════╡
    #   # │ 3      │
    #   # └────────┘
    def set_sorted(descending: false, nulls_last: false)
      wrap_expr(_rbexpr.set_sorted_flag(descending, nulls_last))
    end

    # Aggregate to list.
    #
    # @param maintain_order [Boolean]
    #   Whether to preserve the order of elements in the list. Setting this
    #   to `false` can improve performance, especially within `group_by`.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "a" => [1, 2, 3],
    #       "b" => [4, 5, 6]
    #     }
    #   )
    #   df.select(Polars.all.implode)
    #   # =>
    #   # shape: (1, 2)
    #   # ┌───────────┬───────────┐
    #   # │ a         ┆ b         │
    #   # │ ---       ┆ ---       │
    #   # │ list[i64] ┆ list[i64] │
    #   # ╞═══════════╪═══════════╡
    #   # │ [1, 2, 3] ┆ [4, 5, 6] │
    #   # └───────────┴───────────┘
    def implode(maintain_order: true)
      wrap_expr(_rbexpr.implode(maintain_order))
    end

    # Bin values into buckets and count their occurrences.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # @param bins [Object]
    #   Bin edges. If nil given, we determine the edges based on the data.
    # @param bin_count [Integer]
    #   If `bins` is not provided, `bin_count` uniform bins are created that fully
    #   encompass the data.
    # @param include_category [Boolean]
    #   Include a column that shows the intervals as categories.
    # @param include_breakpoint [Boolean]
    #   Include a column that indicates the upper breakpoint.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => [1, 3, 8, 8, 2, 1, 3]})
    #   df.select(Polars.col("a").hist(bins: [1, 2, 3]))
    #   # =>
    #   # shape: (2, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ u32 │
    #   # ╞═════╡
    #   # │ 3   │
    #   # │ 2   │
    #   # └─────┘
    #
    # @example
    #   df.select(
    #     Polars.col("a").hist(
    #       bins: [1, 2, 3], include_breakpoint: true, include_category: true
    #     )
    #   )
    #   # =>
    #   # shape: (2, 1)
    #   # ┌──────────────────────┐
    #   # │ a                    │
    #   # │ ---                  │
    #   # │ struct[3]            │
    #   # ╞══════════════════════╡
    #   # │ {2.0,"[1.0, 2.0]",3} │
    #   # │ {3.0,"(2.0, 3.0]",2} │
    #   # └──────────────────────┘
    def hist(
      bins: nil,
      bin_count: nil,
      include_category: false,
      include_breakpoint: false
    )
      if !bins.nil?
        if bins.is_a?(::Array)
          bins = Polars::Series.new(bins)
        end
        bins = Utils.parse_into_expression(bins)
      end
      wrap_expr(
        _rbexpr.hist(bins, bin_count, include_category, include_breakpoint)
      )
    end

    # Replace values by different values.
    #
    # @param old [Object]
    #   Value or array of values to replace.
    #   Accepts expression input. Arrays are parsed as Series,
    #   other non-expression inputs are parsed as literals.
    #   Also accepts a mapping of values to their replacement.
    # @param new [Object]
    #   Value or array of values to replace by.
    #   Accepts expression input. Arrays are parsed as Series,
    #   other non-expression inputs are parsed as literals.
    #   Length must match the length of `old` or have length 1.
    #
    # @return [Expr]
    #
    # @example Replace a single value by another value. Values that were not replaced remain unchanged.
    #   df = Polars::DataFrame.new({"a" => [1, 2, 2, 3]})
    #   df.with_columns(replaced: Polars.col("a").replace(2, 100))
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ i64 ┆ i64      │
    #   # ╞═════╪══════════╡
    #   # │ 1   ┆ 1        │
    #   # │ 2   ┆ 100      │
    #   # │ 2   ┆ 100      │
    #   # │ 3   ┆ 3        │
    #   # └─────┴──────────┘
    #
    # @example Replace multiple values by passing arrays to the `old` and `new` parameters.
    #   df.with_columns(replaced: Polars.col("a").replace([2, 3], [100, 200]))
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ i64 ┆ i64      │
    #   # ╞═════╪══════════╡
    #   # │ 1   ┆ 1        │
    #   # │ 2   ┆ 100      │
    #   # │ 2   ┆ 100      │
    #   # │ 3   ┆ 200      │
    #   # └─────┴──────────┘
    #
    # @example Passing a mapping with replacements is also supported as syntactic sugar. Specify a default to set all values that were not matched.
    #   mapping = {2 => 100, 3 => 200}
    #   df.with_columns(replaced: Polars.col("a").replace(mapping, default: -1))
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ i64 ┆ i64      │
    #   # ╞═════╪══════════╡
    #   # │ 1   ┆ -1       │
    #   # │ 2   ┆ 100      │
    #   # │ 2   ┆ 100      │
    #   # │ 3   ┆ 200      │
    #   # └─────┴──────────┘
    #
    # @example Replacing by values of a different data type sets the return type based on a combination of the `new` data type and either the original data type or the default data type if it was set.
    #   df = Polars::DataFrame.new({"a" => ["x", "y", "z"]})
    #   mapping = {"x" => 1, "y" => 2, "z" => 3}
    #   df.with_columns(replaced: Polars.col("a").replace(mapping))
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ str ┆ str      │
    #   # ╞═════╪══════════╡
    #   # │ x   ┆ 1        │
    #   # │ y   ┆ 2        │
    #   # │ z   ┆ 3        │
    #   # └─────┴──────────┘
    #
    # @example
    #   df.with_columns(replaced: Polars.col("a").replace(mapping, default: nil))
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ str ┆ i64      │
    #   # ╞═════╪══════════╡
    #   # │ x   ┆ 1        │
    #   # │ y   ┆ 2        │
    #   # │ z   ┆ 3        │
    #   # └─────┴──────────┘
    #
    # @example Set the `return_dtype` parameter to control the resulting data type directly.
    #   df.with_columns(
    #     replaced: Polars.col("a").replace(mapping, return_dtype: Polars::UInt8)
    #   )
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ str ┆ u8       │
    #   # ╞═════╪══════════╡
    #   # │ x   ┆ 1        │
    #   # │ y   ┆ 2        │
    #   # │ z   ┆ 3        │
    #   # └─────┴──────────┘
    #
    # @example Expression input is supported for all parameters.
    #   df = Polars::DataFrame.new({"a" => [1, 2, 2, 3], "b" => [1.5, 2.5, 5.0, 1.0]})
    #   df.with_columns(
    #     replaced: Polars.col("a").replace(
    #       Polars.col("a").max,
    #       Polars.col("b").sum,
    #       default: Polars.col("b")
    #     )
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬─────┬──────────┐
    #   # │ a   ┆ b   ┆ replaced │
    #   # │ --- ┆ --- ┆ ---      │
    #   # │ i64 ┆ f64 ┆ f64      │
    #   # ╞═════╪═════╪══════════╡
    #   # │ 1   ┆ 1.5 ┆ 1.5      │
    #   # │ 2   ┆ 2.5 ┆ 2.5      │
    #   # │ 2   ┆ 5.0 ┆ 5.0      │
    #   # │ 3   ┆ 1.0 ┆ 10.0     │
    #   # └─────┴─────┴──────────┘
    def replace(old, new = NO_DEFAULT)
      if !default.eql?(NO_DEFAULT)
        return replace_strict(old, new, default: default, return_dtype: return_dtype)
      end

      if new.eql?(NO_DEFAULT) && old.is_a?(Hash)
        new = Series.new(old.values)
        old = Series.new(old.keys)
      else
        if old.is_a?(::Array)
          old = Series.new(old)
        end
        if new.is_a?(::Array)
          new = Series.new(new)
        end
      end

      old = Utils.parse_into_expression(old, str_as_lit: true)
      new = Utils.parse_into_expression(new, str_as_lit: true)

      result = wrap_expr(_rbexpr.replace(old, new))

      if !return_dtype.nil?
        result = result.cast(return_dtype)
      end

      result
    end

    # Replace all values by different values.
    #
    # @param old [Object]
    #   Value or array of values to replace.
    #   Accepts expression input. Arrays are parsed as Series,
    #   other non-expression inputs are parsed as literals.
    #   Also accepts a mapping of values to their replacement as syntactic sugar for
    #   `replace_all(old: Series.new(mapping.keys), new: Series.new(mapping.values))`.
    # @param new [Object]
    #   Value or array of values to replace by.
    #   Accepts expression input. Arrays are parsed as Series,
    #   other non-expression inputs are parsed as literals.
    #   Length must match the length of `old` or have length 1.
    # @param default [Object]
    #   Set values that were not replaced to this value. If no default is specified,
    #   (default), an error is raised if any values were not replaced.
    #   Accepts expression input. Non-expression inputs are parsed as literals.
    # @param return_dtype [Object]
    #   The data type of the resulting expression. If set to `nil` (default),
    #   the data type is determined automatically based on the other inputs.
    #
    # @return [Expr]
    #
    # @note
    #   The global string cache must be enabled when replacing categorical values.
    #
    # @example Replace values by passing arrays to the `old` and `new` parameters.
    #   df = Polars::DataFrame.new({"a" => [1, 2, 2, 3]})
    #   df.with_columns(
    #     replaced: Polars.col("a").replace_strict([1, 2, 3], [100, 200, 300])
    #   )
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ i64 ┆ i64      │
    #   # ╞═════╪══════════╡
    #   # │ 1   ┆ 100      │
    #   # │ 2   ┆ 200      │
    #   # │ 2   ┆ 200      │
    #   # │ 3   ┆ 300      │
    #   # └─────┴──────────┘
    #
    # @example By default, an error is raised if any non-null values were not replaced. Specify a default to set all values that were not matched.
    #   mapping = {2 => 200, 3 => 300}
    #   df.with_columns(replaced: Polars.col("a").replace_strict(mapping, default: -1))
    #   # =>
    #   # shape: (4, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ i64 ┆ i64      │
    #   # ╞═════╪══════════╡
    #   # │ 1   ┆ -1       │
    #   # │ 2   ┆ 200      │
    #   # │ 2   ┆ 200      │
    #   # │ 3   ┆ 300      │
    #   # └─────┴──────────┘
    #
    # @example Replacing by values of a different data type sets the return type based on a combination of the `new` data type and the `default` data type.
    #   df = Polars::DataFrame.new({"a" => ["x", "y", "z"]})
    #   mapping = {"x" => 1, "y" => 2, "z" => 3}
    #   df.with_columns(replaced: Polars.col("a").replace_strict(mapping))
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ str ┆ i64      │
    #   # ╞═════╪══════════╡
    #   # │ x   ┆ 1        │
    #   # │ y   ┆ 2        │
    #   # │ z   ┆ 3        │
    #   # └─────┴──────────┘
    #
    # @example
    #   df.with_columns(replaced: Polars.col("a").replace_strict(mapping, default: "x"))
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ str ┆ str      │
    #   # ╞═════╪══════════╡
    #   # │ x   ┆ 1        │
    #   # │ y   ┆ 2        │
    #   # │ z   ┆ 3        │
    #   # └─────┴──────────┘
    #
    # @example Set the `return_dtype` parameter to control the resulting data type directly.
    #   df.with_columns(
    #     replaced: Polars.col("a").replace_strict(mapping, return_dtype: Polars::UInt8)
    #   )
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬──────────┐
    #   # │ a   ┆ replaced │
    #   # │ --- ┆ ---      │
    #   # │ str ┆ u8       │
    #   # ╞═════╪══════════╡
    #   # │ x   ┆ 1        │
    #   # │ y   ┆ 2        │
    #   # │ z   ┆ 3        │
    #   # └─────┴──────────┘
    #
    # @example Expression input is supported for all parameters.
    #   df = Polars::DataFrame.new({"a" => [1, 2, 2, 3], "b" => [1.5, 2.5, 5.0, 1.0]})
    #   df.with_columns(
    #     replaced: Polars.col("a").replace_strict(
    #       Polars.col("a").max,
    #       Polars.col("b").sum,
    #       default: Polars.col("b")
    #     )
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌─────┬─────┬──────────┐
    #   # │ a   ┆ b   ┆ replaced │
    #   # │ --- ┆ --- ┆ ---      │
    #   # │ i64 ┆ f64 ┆ f64      │
    #   # ╞═════╪═════╪══════════╡
    #   # │ 1   ┆ 1.5 ┆ 1.5      │
    #   # │ 2   ┆ 2.5 ┆ 2.5      │
    #   # │ 2   ┆ 5.0 ┆ 5.0      │
    #   # │ 3   ┆ 1.0 ┆ 10.0     │
    #   # └─────┴─────┴──────────┘
    def replace_strict(
      old,
      new = NO_DEFAULT,
      default: NO_DEFAULT,
      return_dtype: nil
    )
      if new.eql?(NO_DEFAULT) && old.is_a?(Hash)
        new = Series.new(old.values)
        old = Series.new(old.keys)
      end

      old = Utils.parse_into_expression(old, str_as_lit: true, list_as_series: true)
      new = Utils.parse_into_expression(new, str_as_lit: true, list_as_series: true)

      default = default.eql?(NO_DEFAULT) ? nil : Utils.parse_into_expression(default, str_as_lit: true)

      wrap_expr(
        _rbexpr.replace_strict(old, new, default, return_dtype)
      )
    end

    # Evaluate the number of set bits.
    #
    # @return [Expr]
    def bitwise_count_ones
      wrap_expr(_rbexpr.bitwise_count_ones)
    end

    # Evaluate the number of unset bits.
    #
    # @return [Expr]
    def bitwise_count_zeros
      wrap_expr(_rbexpr.bitwise_count_zeros)
    end

    # Evaluate the number most-significant set bits before seeing an unset bit.
    #
    # @return [Expr]
    def bitwise_leading_ones
      wrap_expr(_rbexpr.bitwise_leading_ones)
    end

    # Evaluate the number most-significant unset bits before seeing a set bit.
    #
    # @return [Expr]
    def bitwise_leading_zeros
      wrap_expr(_rbexpr.bitwise_leading_zeros)
    end

    # Evaluate the number least-significant set bits before seeing an unset bit.
    #
    # @return [Expr]
    def bitwise_trailing_ones
      wrap_expr(_rbexpr.bitwise_trailing_ones)
    end

    # Evaluate the number least-significant unset bits before seeing a set bit.
    #
    # @return [Expr]
    def bitwise_trailing_zeros
      wrap_expr(_rbexpr.bitwise_trailing_zeros)
    end

    # Perform an aggregation of bitwise ANDs.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"n" => [-1, 0, 1]})
    #   df.select(Polars.col("n").bitwise_and)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ n   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 0   │
    #   # └─────┘
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {"grouper" => ["a", "a", "a", "b", "b"], "n" => [-1, 0, 1, -1, 1]}
    #   )
    #   df.group_by("grouper", maintain_order: true).agg(Polars.col("n").bitwise_and)
    #   # =>
    #   # shape: (2, 2)
    #   # ┌─────────┬─────┐
    #   # │ grouper ┆ n   │
    #   # │ ---     ┆ --- │
    #   # │ str     ┆ i64 │
    #   # ╞═════════╪═════╡
    #   # │ a       ┆ 0   │
    #   # │ b       ┆ 1   │
    #   # └─────────┴─────┘
    def bitwise_and
      wrap_expr(_rbexpr.bitwise_and)
    end

    # Perform an aggregation of bitwise ORs.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"n" => [-1, 0, 1]})
    #   df.select(Polars.col("n").bitwise_or)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ n   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ -1  │
    #   # └─────┘
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {"grouper" => ["a", "a", "a", "b", "b"], "n" => [-1, 0, 1, -1, 1]}
    #   )
    #   df.group_by("grouper", maintain_order: true).agg(Polars.col("n").bitwise_or)
    #   # =>
    #   # shape: (2, 2)
    #   # ┌─────────┬─────┐
    #   # │ grouper ┆ n   │
    #   # │ ---     ┆ --- │
    #   # │ str     ┆ i64 │
    #   # ╞═════════╪═════╡
    #   # │ a       ┆ -1  │
    #   # │ b       ┆ -1  │
    #   # └─────────┴─────┘
    def bitwise_or
      wrap_expr(_rbexpr.bitwise_or)
    end

    # Perform an aggregation of bitwise XORs.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"n" => [-1, 0, 1]})
    #   df.select(Polars.col("n").bitwise_xor)
    #   # =>
    #   # shape: (1, 1)
    #   # ┌─────┐
    #   # │ n   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ -2  │
    #   # └─────┘
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {"grouper" => ["a", "a", "a", "b", "b"], "n" => [-1, 0, 1, -1, 1]}
    #   )
    #   df.group_by("grouper", maintain_order: true).agg(Polars.col("n").bitwise_xor)
    #   # =>
    #   # shape: (2, 2)
    #   # ┌─────────┬─────┐
    #   # │ grouper ┆ n   │
    #   # │ ---     ┆ --- │
    #   # │ str     ┆ i64 │
    #   # ╞═════════╪═════╡
    #   # │ a       ┆ -2  │
    #   # │ b       ┆ -2  │
    #   # └─────────┴─────┘
    def bitwise_xor
      wrap_expr(_rbexpr.bitwise_xor)
    end

    # Create an object namespace of all list related methods.
    #
    # @return [ListExpr]
    def list
      ListExpr.new(self)
    end

    # Create an object namespace of all array related methods.
    #
    # @return [ArrayExpr]
    def arr
      ArrayExpr.new(self)
    end

    # Create an object namespace of all binary related methods.
    #
    # @return [BinaryExpr]
    def bin
      BinaryExpr.new(self)
    end

    # Create an object namespace of all categorical related methods.
    #
    # @return [CatExpr]
    def cat
      CatExpr.new(self)
    end

    # Create an object namespace of all datetime related methods.
    #
    # @return [DateTimeExpr]
    def dt
      DateTimeExpr.new(self)
    end

    # Create an object namespace of all meta related expression methods.
    #
    # @return [MetaExpr]
    def meta
      MetaExpr.new(self)
    end

    # Create an object namespace of all expressions that modify expression names.
    #
    # @return [NameExpr]
    def name
      NameExpr.new(self)
    end

    # Create an object namespace of all string related methods.
    #
    # @return [StringExpr]
    def str
      StringExpr.new(self)
    end

    # Create an object namespace of all struct related methods.
    #
    # @return [StructExpr]
    def struct
      StructExpr.new(self)
    end

    # Create an object namespace of all map related expressions.
    #
    # @return [MapExpr]
    def map
      MapExpr.new(self)
    end

    # Create an object namespace of all extension type related expressions.
    #
    # @return [ExtensionExpr]
    def ext
      ExtensionExpr.new(self)
    end

    private

    def wrap_expr(expr)
      Utils.wrap_expr(expr)
    end

    def _to_rbexpr(other)
      _to_expr(other)._rbexpr
    end

    def _to_expr(other)
      other.is_a?(Expr) ? other : F.lit(other)
    end

    def _prepare_alpha(com, span, half_life, alpha)
      if [com, span, half_life, alpha].count { |v| !v.nil? } > 1
        raise ArgumentError, "Parameters 'com', 'span', 'half_life', and 'alpha' are mutually exclusive"
      end

      if !com.nil?
        if com < 0.0
          raise ArgumentError, "Require 'com' >= 0 (found #{com})"
        end
        alpha = 1.0 / (1.0 + com)

      elsif !span.nil?
        if span < 1.0
          raise ArgumentError, "Require 'span' >= 1 (found #{span})"
        end
        alpha = 2.0 / (span + 1.0)

      elsif !half_life.nil?
        if half_life <= 0.0
          raise ArgumentError, "Require 'half_life' > 0 (found #{half_life})"
        end
        alpha = 1.0 - Math.exp(-Math.log(2.0) / half_life)

      elsif alpha.nil?
        raise ArgumentError, "One of 'com', 'span', 'half_life', or 'alpha' must be set"

      elsif alpha <= 0 || alpha > 1
        raise ArgumentError, "Require 0 < 'alpha' <= 1 (found #{alpha})"
      end

      alpha
    end

    def _prepare_rolling_by_window_args(window_size)
      window_size
    end
  end
end
