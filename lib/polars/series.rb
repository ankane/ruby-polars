module Polars
  # A Series represents a single column in a polars DataFrame.
  class Series
    include ExprDispatch

    # Create a new Series.
    #
    # @param name [String, Array, nil]
    #   Name of the series. Will be used as a column name when used in a DataFrame.
    #   When not specified, name is set to an empty string.
    # @param values [Array, nil]
    #   One-dimensional data in various forms. Supported are: Array and Series.
    # @param dtype [Symbol, nil]
    #   Polars dtype of the Series data. If not specified, the dtype is inferred.
    # @param strict [Boolean]
    #   Throw error on numeric overflow.
    # @param nan_to_null [Boolean]
    #   Not used.
    #
    # @example Constructing a Series by specifying name and values positionally:
    #   s = Polars::Series.new("a", [1, 2, 3])
    #
    # @example Notice that the dtype is automatically inferred as a polars `Int64`:
    #   s.dtype
    #   # => Polars::Int64
    #
    # @example Constructing a Series with a specific dtype:
    #   s2 = Polars::Series.new("a", [1, 2, 3], dtype: Polars::Float32)
    #
    # @example It is possible to construct a Series with values as the first positional argument. This syntax considered an anti-pattern, but it can be useful in certain scenarios. You must specify any other arguments through keywords.
    #   s3 = Polars::Series.new([1, 2, 3])
    def initialize(name = nil, values = nil, dtype: nil, strict: true, nan_to_null: false)
      # If 'Unknown' treat as nil to trigger type inference
      if dtype == Unknown
        dtype = nil
      elsif !dtype.nil? && !Utils.is_polars_dtype(dtype)
        dtype = Utils.parse_into_dtype(dtype)
      end

      # Handle case where values are passed as the first argument
      original_name = nil
      if name.nil?
        name = ""
      elsif name.is_a?(::String)
        original_name = name
      else
        if values.nil?
          values = name
          name = ""
        else
          raise TypeError, "Series name must be a string"
        end
      end

      if values.is_a?(::Array) || values.is_a?(Range)
        self._s = Utils.sequence_to_rbseries(
          name,
          values,
          dtype: dtype,
          strict: strict
        )
      elsif values.nil?
        self._s = Utils.sequence_to_rbseries(name, [], dtype: dtype)
      elsif defined?(Numo::NArray) && values.is_a?(Numo::NArray)
        self._s = Utils.numo_to_rbseries(name, values, strict: strict, nan_to_null: nan_to_null)

        if !dtype.nil?
          self._s = cast(dtype, strict: strict)._s
        end
      elsif values.is_a?(Series)
        self._s = Utils.series_to_rbseries(original_name, values, dtype: dtype, strict: strict)
      elsif values.is_a?(DataFrame)
        self._s = Utils.dataframe_to_rbseries(
          original_name, values, dtype: dtype, strict: strict
        )
      elsif values.respond_to?(:arrow_c_stream)
        self._s = RbSeries.from_arrow_c_stream(values)
      else
        raise TypeError, "Series constructor called with unsupported type; got #{values.class.name}"
      end
    end

    # @private
    def self._from_rbseries(s)
      series = Series.allocate
      series._s = s
      series
    end

    # Get the data type of this Series.
    #
    # @return [Symbol]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.dtype
    #   # => Polars::Int64
    def dtype
      _s.dtype
    end

    # Get flags that are set on the Series.
    #
    # @return [Hash]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.flags
    #   # => {"SORTED_ASC"=>false, "SORTED_DESC"=>false}
    def flags
      out = {
        "SORTED_ASC" => _s.is_sorted_flag,
        "SORTED_DESC" => _s.is_sorted_reverse_flag
      }
      if dtype.is_a?(List)
        out["FAST_EXPLODE"] = _s.can_fast_explode_flag
      end
      out
    end

    # Get the name of this Series.
    #
    # @return [String]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.name
    #   # => "a"
    def name
      _s.name
    end

    # Shape of this Series.
    #
    # @return [Array]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.shape
    #   # => [3]
    def shape
      [_s.len]
    end

    # Returns a string representing the Series.
    #
    # @return [String]
    def to_s
      _s.to_s
    end
    alias_method :inspect, :to_s

    # Bitwise AND.
    #
    # @return [Series]
    def &(other)
      if !other.is_a?(Series)
        other = Series.new([other])
      end
      Utils.wrap_s(_s.bitand(other._s))
    end

    # Bitwise OR.
    #
    # @return [Series]
    def |(other)
      if !other.is_a?(Series)
        other = Series.new([other])
      end
      Utils.wrap_s(_s.bitor(other._s))
    end

    # Bitwise XOR.
    #
    # @return [Series]
    def ^(other)
      if !other.is_a?(Series)
        other = Series.new([other])
      end
      Utils.wrap_s(_s.bitxor(other._s))
    end

    # Equal.
    #
    # @return [Series]
    def ==(other)
      _comp(other, :eq)
    end

    # Not equal.
    #
    # @return [Series]
    def !=(other)
      _comp(other, :neq)
    end

    # Greater than.
    #
    # @return [Series]
    def >(other)
      _comp(other, :gt)
    end

    # Less than.
    #
    # @return [Series]
    def <(other)
      _comp(other, :lt)
    end

    # Greater than or equal.
    #
    # @return [Series]
    def >=(other)
      _comp(other, :gt_eq)
    end

    # Less than or equal.
    #
    # @return [Series]
    def <=(other)
      _comp(other, :lt_eq)
    end

    # Method equivalent of operator expression `series <= other`.
    #
    # @return [Series]
    def le(other)
      self <= other
    end

    # Method equivalent of operator expression `series < other`.
    #
    # @return [Series]
    def lt(other)
      self < other
    end

    # Method equivalent of operator expression `series == other`.
    #
    # @return [Series]
    def eq(other)
      self == other
    end

    # Method equivalent of equality operator `series == other` where `nil == nil`.
    #
    # This differs from the standard `ne` where null values are propagated.
    #
    # @param other [Object]
    #   A literal or expression value to compare with.
    #
    # @return [Object]
    #
    # @example
    #   s1 = Polars::Series.new("a", [333, 200, nil])
    #   s2 = Polars::Series.new("a", [100, 200, nil])
    #   s1.eq(s2)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         false
    #   #         true
    #   #         null
    #   # ]
    #
    # @example
    #   s1.eq_missing(s2)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         false
    #   #         true
    #   #         true
    #   # ]
    def eq_missing(other)
      if other.is_a?(Expr)
        return Polars.lit(self).eq_missing(other)
      end
      to_frame.select(Polars.col(name).eq_missing(other)).to_series
    end

    # Method equivalent of operator expression `series != other`.
    #
    # @return [Series]
    def ne(other)
      self != other
    end

    # Method equivalent of equality operator `series != other` where `nil == nil`.
    #
    # This differs from the standard `ne` where null values are propagated.
    #
    # @param other [Object]
    #   A literal or expression value to compare with.
    #
    # @return [Object]
    #
    # @example
    #   s1 = Polars::Series.new("a", [333, 200, nil])
    #   s2 = Polars::Series.new("a", [100, 200, nil])
    #   s1.ne(s2)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         true
    #   #         false
    #   #         null
    #   # ]
    #
    # @example
    #   s1.ne_missing(s2)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         true
    #   #         false
    #   #         false
    #   # ]
    def ne_missing(other)
      if other.is_a?(Expr)
        return Polars.lit(self).ne_missing(other)
      end
      to_frame.select(Polars.col(name).ne_missing(other)).to_series
    end

    # Method equivalent of operator expression `series >= other`.
    #
    # @return [Series]
    def ge(other)
      self >= other
    end

    # Method equivalent of operator expression `series > other`.
    #
    # @return [Series]
    def gt(other)
      self > other
    end

    # Performs addition.
    #
    # @return [Series]
    def +(other)
      _arithmetic(other, :add)
    end

    # Performs subtraction.
    #
    # @return [Series]
    def -(other)
      _arithmetic(other, :sub)
    end

    # Performs multiplication.
    #
    # @return [Series]
    def *(other)
      if dtype.temporal?
        raise ArgumentError, "first cast to integer before multiplying datelike dtypes"
      elsif other.is_a?(DataFrame)
        other * self
      else
        _arithmetic(other, :mul)
      end
    end

    # Performs division.
    #
    # @return [Series]
    def /(other)
      if dtype.temporal?
        raise ArgumentError, "first cast to integer before dividing datelike dtypes"
      end

      if dtype.float?
        return _arithmetic(other, :div)
      end

      cast(Float64) / other
    end

    # Returns the modulo.
    #
    # @return [Series]
    def %(other)
      if dtype.temporal?
        raise ArgumentError, "first cast to integer before applying modulo on datelike dtypes"
      end
      _arithmetic(other, :rem)
    end

    # Raises to the power of exponent.
    #
    # @return [Series]
    def **(power)
      if dtype.temporal?
        raise ArgumentError, "first cast to integer before raising datelike dtypes to a power"
      end
      to_frame.select(Polars.col(name).pow(power)).to_series
    end

    # Performs boolean not.
    #
    # @return [Series]
    def !
      if dtype == Boolean
        return Utils.wrap_s(_s.not_)
      end
      raise NotImplementedError
    end

    # Performs negation.
    #
    # @return [Series]
    def -@
      0 - self
    end

    # Returns an enumerator.
    #
    # @return [Object]
    def each
      return to_enum(:each) unless block_given?

      length.times do |i|
        yield self[i]
      end
    end

    # Returns elements of the Series.
    #
    # @return [Object]
    def [](item)
      if item.is_a?(Series) && [UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64].include?(item.dtype)
        return Utils.wrap_s(_s.gather_with_series(_pos_idxs(item)._s))
      end

      if item.is_a?(Series) && item.bool?
        return filter(item)
      end

      if item.is_a?(Integer)
        if item < 0
          item = len + item
        end

        return _s.get_index(item)
      end

      if item.is_a?(Range)
        return Slice.new(self).apply(item)
      end

      if Utils.is_int_sequence(item)
        return Utils.wrap_s(_s.gather_with_series(_pos_idxs(Series.new("", item))._s))
      end

      raise ArgumentError, "Cannot get item of type: #{item.class.name}"
    end

    # Sets an element of the Series.
    #
    # @return [Object]
    def []=(key, value)
      if value.is_a?(::Array)
        if dtype.numeric? || dtype.temporal?
          scatter(key, value)
          return
        end
        raise ArgumentError, "cannot set Series of dtype: #{dtype} with list/tuple as value; use a scalar value"
      end

      if key.is_a?(Series)
        if key.dtype == Boolean
          self._s = set(key, value)._s
        elsif key.dtype == UInt64
          self._s = scatter(key.cast(UInt32), value)._s
        elsif key.dtype == UInt32
          self._s = scatter(key, value)._s
        else
          raise Todo
        end
      elsif key.is_a?(::Array)
        s = Utils.wrap_s(Utils.sequence_to_rbseries("", key, dtype: UInt32))
        self[s] = value
      elsif key.is_a?(Range)
        s = Series.new("", key, dtype: UInt32)
        self[s] = value
      elsif key.is_a?(Integer)
        self[[key]] = value
      else
        raise ArgumentError, "cannot use #{key} for indexing"
      end
    end

    # @private
    def arrow_c_stream
      _s.arrow_c_stream
    end

    # Return the Series as a scalar, or return the element at the given index.
    #
    # If no index is provided, this is equivalent to `s[0]`, with a check
    # that the shape is (1,). With an index, this is equivalent to `s[index]`.
    #
    # @return [Object]
    #
    # @example
    #   s1 = Polars::Series.new("a", [1])
    #   s1.item
    #   # => 1
    #
    # @example
    #   s2 = Polars::Series.new("a", [9, 8, 7])
    #   s2.cum_sum.item(-1)
    #   # => 24
    def item(index = nil)
      if index.nil?
        if len != 1
          msg = (
            "can only call '.item' if the Series is of length 1," +
            " or an explicit index is provided (Series is of length #{len})"
          )
          raise ArgumentError, msg
        end
        return _s.get_index(0)
      end

      _s.get_index_signed(index)
    end

    # Return an estimation of the total (heap) allocated size of the Series.
    #
    # Estimated size is given in the specified unit (bytes by default).
    #
    # This estimation is the sum of the size of its buffers, validity, including
    # nested arrays. Multiple arrays may share buffers and bitmaps. Therefore, the
    # size of 2 arrays is not the sum of the sizes computed from this function. In
    # particular, StructArray's size is an upper bound.
    #
    # When an array is sliced, its allocated size remains constant because the buffer
    # unchanged. However, this function will yield a smaller number. This is because
    # this function returns the visible size of the buffer, not its total capacity.
    #
    # FFI buffers are included in this estimation.
    #
    # @param unit ["b", "kb", "mb", "gb", "tb"]
    #   Scale the returned size to the given unit.
    #
    # @return [Numeric]
    #
    # @example
    #   s = Polars::Series.new("values", 1..1_000_000, dtype: Polars::UInt32)
    #   s.estimated_size
    #   # => 4000000
    #   s.estimated_size("mb")
    #   # => 3.814697265625
    def estimated_size(unit = "b")
      sz = _s.estimated_size
      Utils.scale_bytes(sz, to: unit)
    end

    # Compute the square root of the elements.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, 2, 3])
    #   s.sqrt
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         1.0
    #   #         1.414214
    #   #         1.732051
    #   # ]
    def sqrt
      super
    end

    # Compute the cube root of the elements.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, 2, 3])
    #   s.cbrt
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         1.0
    #   #         1.259921
    #   #         1.44225
    #   # ]
    def cbrt
      super
    end

    # Check if any boolean value in the column is `true`.
    #
    # @return [Boolean]
    #
    # @example
    #   Polars::Series.new([true, false]).any?
    #   # => true
    #
    # @example
    #   Polars::Series.new([false, false]).any?
    #   # => false
    #
    # @example
    #   Polars::Series.new([nil, false]).any?
    #   # => false
    def any?(ignore_nulls: true, &block)
      if block_given?
        map_elements(return_dtype: Boolean, skip_nulls: ignore_nulls, &block).any?
      else
        _s.any(ignore_nulls)
      end
    end
    alias_method :any, :any?

    # Check if all boolean values in the column are `true`.
    #
    # @return [Boolean]
    #
    # @example
    #   Polars::Series.new([true, true]).all?
    #   # => true
    #
    # @example
    #   Polars::Series.new([false, true]).all?
    #   # => false
    #
    # @example
    #   Polars::Series.new([nil, true]).all?
    #   # => true
    def all?(ignore_nulls: true, &block)
      if block_given?
        map_elements(return_dtype: Boolean, skip_nulls: ignore_nulls, &block).all?
      else
        _s.all(ignore_nulls)
      end
    end
    alias_method :all, :all?

    # Check if all boolean values in the column are `false`.
    #
    # @return [Boolean]
    #
    # @example
    #   Polars::Series.new([true, false]).none?
    #   # => false
    #
    # @example
    #   Polars::Series.new([false, false]).none?
    #   # => true
    #
    # @example
    #   Polars::Series.new([nil, false]).none?
    #   # => true
    def none?(&block)
      if block_given?
        map_elements(return_dtype: Boolean, &block).none?
      else
        to_frame.select(Polars.col(name).is_not.all).to_series[0]
      end
    end
    alias_method :none, :none?

    # Compute the logarithm to a given base.
    #
    # @param base [Float]
    #   Given base, defaults to `Math::E`.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, 2, 3])
    #   s.log
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         0.0
    #   #         0.693147
    #   #         1.098612
    #   # ]
    def log(base = Math::E)
      super
    end

    # Compute the natural logarithm of the input array plus one, element-wise.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, 2, 3])
    #   s.log1p
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         0.693147
    #   #         1.098612
    #   #         1.386294
    #   # ]
    def log1p
      super
    end

    # Compute `x * log(y)` to a given base, where `x` is this Series.
    #
    # The result is 0 where `x` is 0, unless `y` is NaN, so `0 * log(0)` is 0.
    #
    # @param y [Object]
    #   The values to take the logarithm of.
    # @param base [Float]
    #   Given base, defaults to `e`
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([0, 1, 2, 3])
    #   s.x_log_y(Polars::Series.new([0, 2, 4, 8]), base: 2)
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [f64]
    #   # [
    #   #         0.0
    #   #         1.0
    #   #         4.0
    #   #         9.0
    #   # ]
    def x_log_y(y, base: Math::E)
      super
    end

    # Compute the base 10 logarithm of the input array, element-wise.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([10, 100, 1000])
    #   s.log10
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         1.0
    #   #         2.0
    #   #         3.0
    #   # ]
    def log10
      super
    end

    # Compute the exponential, element-wise.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, 2, 3])
    #   s.exp
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         2.718282
    #   #         7.389056
    #   #         20.085537
    #   # ]
    def exp
      super
    end

    # Compute the error function, element-wise.
    #
    # See [Wikipedia](https://en.wikipedia.org/wiki/Error_function).
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([-1, 0, 1])
    #   s.erf
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         -0.842701
    #   #         0.0
    #   #         0.842701
    #   # ]
    def erf
      super
    end

    # Compute the complementary error function, element-wise.
    #
    # See [Wikipedia](https://en.wikipedia.org/wiki/Error_function).
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([-1, 0, 1])
    #   s.erfc
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         1.842701
    #   #         1.0
    #   #         0.157299
    #   # ]
    def erfc
      super
    end

    # Create a new Series that copies data from this Series without null values.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1.0, nil, 3.0, Float::NAN])
    #   s.drop_nulls
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         1.0
    #   #         3.0
    #   #         NaN
    #   # ]
    def drop_nulls
      super
    end

    # Drop NaN values.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1.0, nil, 3.0, Float::NAN])
    #   s.drop_nans
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         1.0
    #   #         null
    #   #         3.0
    #   # ]
    def drop_nans
      super
    end

    # Cast this Series to a DataFrame.
    #
    # @return [DataFrame]
    #
    # @example
    #   s = Polars::Series.new("a", [123, 456])
    #   s.to_frame
    #   # =>
    #   # shape: (2, 1)
    #   # ┌─────┐
    #   # │ a   │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 123 │
    #   # │ 456 │
    #   # └─────┘
    #
    # @example
    #   s.to_frame("xyz")
    #   # =>
    #   # shape: (2, 1)
    #   # ┌─────┐
    #   # │ xyz │
    #   # │ --- │
    #   # │ i64 │
    #   # ╞═════╡
    #   # │ 123 │
    #   # │ 456 │
    #   # └─────┘
    def to_frame(name = nil)
      if name
        return Utils.wrap_df(RbDataFrame.new([rename(name)._s]))
      end
      Utils.wrap_df(RbDataFrame.new([_s]))
    end

    # Quick summary statistics of a series.
    #
    # Series with mixed datatypes will return summary statistics for the datatype of
    # the first value.
    #
    # @param percentiles [Array]
    #   One or more percentiles to include in the summary statistics (if the
    #   Series has a numeric dtype). All values must be in the range `[0, 1]`.
    # @param interpolation ['nearest', 'higher', 'lower', 'midpoint', 'linear', 'equiprobable']
    #   Interpolation method used when calculating percentiles.
    #
    # @return [DataFrame]
    #
    # @example
    #   s = Polars::Series.new([1, 2, 3, 4, 5])
    #   s.describe
    #   # =>
    #   # shape: (9, 2)
    #   # ┌────────────┬──────────┐
    #   # │ statistic  ┆ value    │
    #   # │ ---        ┆ ---      │
    #   # │ str        ┆ f64      │
    #   # ╞════════════╪══════════╡
    #   # │ count      ┆ 5.0      │
    #   # │ null_count ┆ 0.0      │
    #   # │ mean       ┆ 3.0      │
    #   # │ std        ┆ 1.581139 │
    #   # │ min        ┆ 1.0      │
    #   # │ 25%        ┆ 2.0      │
    #   # │ 50%        ┆ 3.0      │
    #   # │ 75%        ┆ 4.0      │
    #   # │ max        ┆ 5.0      │
    #   # └────────────┴──────────┘
    #
    # @example Non-numeric data types may not have all statistics available.
    #   s = Polars::Series.new(["aa", "aa", nil, "bb", "cc"])
    #   s.describe
    #   # =>
    #   # shape: (4, 2)
    #   # ┌────────────┬───────┐
    #   # │ statistic  ┆ value │
    #   # │ ---        ┆ ---   │
    #   # │ str        ┆ str   │
    #   # ╞════════════╪═══════╡
    #   # │ count      ┆ 4     │
    #   # │ null_count ┆ 1     │
    #   # │ min        ┆ aa    │
    #   # │ max        ┆ cc    │
    #   # └────────────┴───────┘
    def describe(
      percentiles: [0.25, 0.5, 0.75],
      interpolation: "nearest"
    )
      stats = to_frame.describe(
        percentiles: percentiles,
        interpolation: interpolation
      )
      stats.columns = ["statistic", "value"]
      stats.filter(F.col("value").is_not_null)
    end

    # Reduce this Series to the sum value.
    #
    # @return [Numeric]
    #
    # @note
    #   Dtypes in \\\\{Int8, UInt8, Int16, UInt16} are cast to
    #   Int64 before summing to prevent overflow issues.
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.sum
    #   # => 6
    def sum
      _s.sum
    end

    # Reduce this Series to the mean value.
    #
    # @return [Float, nil]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.mean
    #   # => 2.0
    def mean
      _s.mean
    end

    # Reduce this Series to the product value.
    #
    # @return [Numeric]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.product
    #   # => 6
    def product
      to_frame.select(Polars.col(name).product).to_series[0]
    end

    # Raise to the power of the given exponent.
    #
    # If the exponent is float, the result follows the dtype of exponent.
    # Otherwise, it follows dtype of base.
    #
    # @param exponent [Numeric]
    #   The exponent. Accepts Series input.
    #
    # @return [Series]
    #
    # @example Raising integers to positive integers results in integers:
    #   s = Polars::Series.new("foo", [1, 2, 3, 4])
    #   s.pow(3)
    #   # =>
    #   # shape: (4,)
    #   # Series: 'foo' [i64]
    #   # [
    #   #         1
    #   #         8
    #   #         27
    #   #         64
    #   # ]
    #
    # @example In order to raise integers to negative integers, you can cast either the base or the exponent to float:
    #   s.pow(-3.0)
    #   # =>
    #   # shape: (4,)
    #   # Series: 'foo' [f64]
    #   # [
    #   #         1.0
    #   #         0.125
    #   #         0.037037
    #   #         0.015625
    #   # ]
    def pow(exponent)
      to_frame.select_seq(F.col(name).pow(exponent)).to_series
    end

    # Get the minimal value in this Series.
    #
    # @return [Object]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.min
    #   # => 1
    def min
      _s.min
    end

    # Get the minimum value in this Series, ordered by an expression.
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
    #   s = Polars::Series.new("a", [-2.0, Float::NAN, 1.0])
    #   s.min_by(Polars.col("a").abs)
    #   # => 1.0
    def min_by(by)
      to_frame.select_seq(F.col(name).min_by(by)).item
    end

    # Get the maximum value in this Series.
    #
    # @return [Object]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.max
    #   # => 3
    def max
      _s.max
    end

    # Get the maximum value in this Series, ordered by an expression.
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
    # @return [Object]
    #
    # @example
    #   s = Polars::Series.new("a", [-2.0, Float::NAN, 1.0])
    #   s.max_by(Polars.col("a").abs)
    #   # => -2.0
    def max_by(by)
      to_frame.select_seq(F.col(name).max_by(by)).item
    end

    # Get maximum value, but propagate/poison encountered NaN values.
    #
    # @return [Object]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 3, 4])
    #   s.nan_max
    #   # => 4
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, Float::NAN, 4.0])
    #   s.nan_max
    #   # => NaN
    def nan_max
      to_frame.select(F.col(name).nan_max)[0, 0]
    end

    # Get minimum value, but propagate/poison encountered NaN values.
    #
    # @return [Object]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 3, 4])
    #   s.nan_min
    #   # => 1
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, Float::NAN, 4.0])
    #   s.nan_min
    #   # => NaN
    def nan_min
      to_frame.select(F.col(name).nan_min)[0, 0]
    end

    # Get the standard deviation of this Series.
    #
    # @param ddof [Integer]
    #  “Delta Degrees of Freedom”: the divisor used in the calculation is N - ddof,
    #   where N represents the number of elements.
    #
    # @return [Float, nil]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.std
    #   # => 1.0
    def std(ddof: 1)
      if !dtype.numeric?
        nil
      else
        to_frame.select(Polars.col(name).std(ddof: ddof)).to_series[0]
      end
    end

    # Get variance of this Series.
    #
    # @param ddof [Integer]
    #  “Delta Degrees of Freedom”: the divisor used in the calculation is N - ddof,
    #   where N represents the number of elements.
    #
    # @return [Float, nil]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.var
    #   # => 1.0
    def var(ddof: 1)
      if !dtype.numeric?
        nil
      else
        to_frame.select(Polars.col(name).var(ddof: ddof)).to_series[0]
      end
    end

    # Get the median of this Series.
    #
    # @return [Float, nil]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.median
    #   # => 2.0
    def median
      _s.median
    end

    # Get the quantile value of this Series.
    #
    # @param quantile [Float, nil]
    #   Quantile between 0.0 and 1.0.
    # @param interpolation ["nearest", "higher", "lower", "midpoint", "linear"]
    #   Interpolation method.
    #
    # @return [Float, nil]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.quantile(0.5)
    #   # => 2.0
    def quantile(quantile, interpolation: "nearest")
      _s.quantile(quantile, interpolation)
    end

    # Get dummy variables.
    #
    # @param separator [String]
    #   Separator/delimiter used when generating column names.
    # @param drop_first [Boolean]
    #   Remove the first category from the variable being encoded.
    # @param drop_nulls [Boolean]
    #   If there are `nil` values in the series, a `null` column is not generated.
    #
    # @return [DataFrame]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.to_dummies
    #   # =>
    #   # shape: (3, 3)
    #   # ┌─────┬─────┬─────┐
    #   # │ a_1 ┆ a_2 ┆ a_3 │
    #   # │ --- ┆ --- ┆ --- │
    #   # │ u8  ┆ u8  ┆ u8  │
    #   # ╞═════╪═════╪═════╡
    #   # │ 1   ┆ 0   ┆ 0   │
    #   # │ 0   ┆ 1   ┆ 0   │
    #   # │ 0   ┆ 0   ┆ 1   │
    #   # └─────┴─────┴─────┘
    def to_dummies(separator: "_", drop_first: false, drop_nulls: false)
      Utils.wrap_df(_s.to_dummies(separator, drop_first, drop_nulls))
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
    # @return [Series]
    #
    # @example Divide the column into three categories.
    #   s = Polars::Series.new("foo", [-2, -1, 0, 1, 2])
    #   s.cut([-1, 1], labels: ["a", "b", "c"])
    #   # =>
    #   # shape: (5,)
    #   # Series: 'foo' [enum]
    #   # [
    #   #         "a"
    #   #         "a"
    #   #         "b"
    #   #         "b"
    #   #         "c"
    #   # ]
    #
    # @example Create a DataFrame with the breakpoint and category for each value.
    #   cut = s.cut([-1, 1], include_breaks: true).alias("cut")
    #   s.to_frame.with_columns(cut).unnest("cut")
    #   # =>
    #   # shape: (5, 3)
    #   # ┌─────┬─────────────┬────────────┐
    #   # │ foo ┆ break_point ┆ category   │
    #   # │ --- ┆ ---         ┆ ---        │
    #   # │ i64 ┆ f64         ┆ enum       │
    #   # ╞═════╪═════════════╪════════════╡
    #   # │ -2  ┆ -1.0        ┆ (-inf, -1] │
    #   # │ -1  ┆ -1.0        ┆ (-inf, -1] │
    #   # │ 0   ┆ 1.0         ┆ (-1, 1]    │
    #   # │ 1   ┆ 1.0         ┆ (-1, 1]    │
    #   # │ 2   ┆ inf         ┆ (1, inf]   │
    #   # └─────┴─────────────┴────────────┘
    def cut(breaks, labels: nil, left_closed: false, include_breaks: false)
      result = (
        to_frame
        .select(
          Polars.col(name).cut(
            breaks,
            labels: labels,
            left_closed: left_closed,
            include_breaks: include_breaks
          )
        )
        .to_series
      )

      if include_breaks
        result = result.struct.rename_fields(["break_point", "category"])
      end

      result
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
    # @param quantiles [Object]
    #   Either an array of quantile probabilities between 0 and 1 or a positive
    #   integer determining the number of bins with uniform probability.
    # @param labels [Array]
    #   Names of the categories. The number of labels must be equal to the number
    #   of cut points plus one.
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
    # @return [Series]
    #
    # @example Divide a column into three categories according to pre-defined quantile probabilities.
    #   s = Polars::Series.new("foo", [-2, -1, 0, 1, 2])
    #   s.qcut([0.25, 0.75], labels: ["a", "b", "c"])
    #   # =>
    #   # shape: (5,)
    #   # Series: 'foo' [cat]
    #   # [
    #   #         "a"
    #   #         "a"
    #   #         "b"
    #   #         "b"
    #   #         "c"
    #   # ]
    #
    # @example Divide a column into two categories using uniform quantile probabilities.
    #   s.qcut(2, labels: ["low", "high"], left_closed: true)
    #   # =>
    #   # shape: (5,)
    #   # Series: 'foo' [cat]
    #   # [
    #   #         "low"
    #   #         "low"
    #   #         "high"
    #   #         "high"
    #   #         "high"
    #   # ]
    #
    # @example Create a DataFrame with the breakpoint and category for each value.
    #   cut = s.qcut([0.25, 0.75], include_breaks: true).alias("cut")
    #   s.to_frame.with_columns(cut).unnest("cut")
    #   # =>
    #   # shape: (5, 3)
    #   # ┌─────┬─────────────┬────────────┐
    #   # │ foo ┆ break_point ┆ category   │
    #   # │ --- ┆ ---         ┆ ---        │
    #   # │ i64 ┆ f64         ┆ cat        │
    #   # ╞═════╪═════════════╪════════════╡
    #   # │ -2  ┆ -1.0        ┆ (-inf, -1] │
    #   # │ -1  ┆ -1.0        ┆ (-inf, -1] │
    #   # │ 0   ┆ 1.0         ┆ (-1, 1]    │
    #   # │ 1   ┆ 1.0         ┆ (-1, 1]    │
    #   # │ 2   ┆ inf         ┆ (1, inf]   │
    #   # └─────┴─────────────┴────────────┘
    def qcut(quantiles, labels: nil, left_closed: false, allow_duplicates: false, include_breaks: false)
      result = (
        to_frame
        .select(
          Polars.col(name).qcut(
            quantiles,
            labels: labels,
            left_closed: left_closed,
            allow_duplicates: allow_duplicates,
            include_breaks: include_breaks
          )
        )
        .to_series
      )

      if include_breaks
        result = result.struct.rename_fields(["break_point", "category"])
      end

      result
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
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("foo", [-2, -1, 0, 1, 2])
    #   s.bin_intervals([-1, 1], labels: ["a", "b", "c"])
    #   # =>
    #   # shape: (5,)
    #   # Series: 'foo' [enum]
    #   # [
    #   #         "a"
    #   #         "b"
    #   #         "b"
    #   #         "c"
    #   #         "c"
    #   # ]
    def bin_intervals(
      intervals,
      labels:,
      include_intervals: false,
      right_closed: false
    )
      super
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
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("x", [1, 1, 2, 2])
    #   s.bin_quantiles([0.1, 0.25, 0.75], labels: ["a", "b", "c", "d"])
    #   # =>
    #   # shape: (4,)
    #   # Series: 'x' [enum]
    #   # [
    #   #         "c"
    #   #         "c"
    #   #         "d"
    #   #         "d"
    #   # ]
    def bin_quantiles(
      quantiles,
      labels:,
      include_intervals: false,
      right_closed: false
    )
      super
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
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("x", [1, 1, 2, 2])
    #   s.bin_ranks([0.25, 0.75], labels: ["low", "mid", "high"])
    #   # =>
    #   # shape: (4,)
    #   # Series: 'x' [enum]
    #   # [
    #   #         "low"
    #   #         "mid"
    #   #         "mid"
    #   #         "high"
    #   # ]
    def bin_ranks(
      ranks,
      labels:,
      include_intervals: false
    )
      super
    end

    # Get the lengths of runs of identical values.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("s", [1, 1, 2, 1, nil, 1, 3, 3])
    #   s.rle.struct.unnest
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
      super
    end

    # Map values to run IDs.
    #
    # Similar to RLE, but it maps each value to an ID corresponding to the run into
    # which it falls. This is especially useful when you want to define groups by
    # runs of identical values rather than the values themselves.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("s", [1, 1, 2, 1, nil, 1, 3, 3])
    #   s.rle_id
    #   # =>
    #   # shape: (8,)
    #   # Series: 's' [u32]
    #   # [
    #   #         0
    #   #         0
    #   #         1
    #   #         2
    #   #         3
    #   #         4
    #   #         5
    #   #         5
    #   # ]
    def rle_id
      super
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
    # @return [DataFrame]
    #
    # @example
    #   a = Polars::Series.new("a", [1, 3, 8, 8, 2, 1, 3])
    #   a.hist(bin_count: 4)
    #   # =>
    #   # shape: (4, 3)
    #   # ┌────────────┬─────────────┬───────┐
    #   # │ breakpoint ┆ category    ┆ count │
    #   # │ ---        ┆ ---         ┆ ---   │
    #   # │ f64        ┆ cat         ┆ u32   │
    #   # ╞════════════╪═════════════╪═══════╡
    #   # │ 2.75       ┆ [1.0, 2.75] ┆ 3     │
    #   # │ 4.5        ┆ (2.75, 4.5] ┆ 2     │
    #   # │ 6.25       ┆ (4.5, 6.25] ┆ 0     │
    #   # │ 8.0        ┆ (6.25, 8.0] ┆ 2     │
    #   # └────────────┴─────────────┴───────┘
    def hist(
      bins: nil,
      bin_count: nil,
      include_category: true,
      include_breakpoint: true
    )
      out = (
        to_frame
        .select_seq(
          F.col(name).hist(
            bins: bins,
            bin_count: bin_count,
            include_category: include_category,
            include_breakpoint: include_breakpoint
          )
        )
        .to_series
      )
      if !include_breakpoint && !include_category
        out.to_frame
      else
        out.struct.unnest
      end
    end

    # Count the unique values in a Series.
    #
    # @param sort [Boolean]
    #   Ensure the output is sorted from most values to least.
    # @param parallel [Boolean]
    #   Execute the computation in parallel.
    # @param name [String]
    #   Give the resulting count column a specific name; if `normalize` is
    #   true this defaults to "proportion", otherwise defaults to "count".
    # @param normalize [Boolean]
    #   If true, the count is returned as the relative frequency of unique
    #   values normalized to 1.0.
    #
    # @return [DataFrame]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 2, 3])
    #   s.value_counts.sort("a")
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬────────┐
    #   # │ a   ┆ counts │
    #   # │ --- ┆ ---    │
    #   # │ i64 ┆ u32    │
    #   # ╞═════╪════════╡
    #   # │ 1   ┆ 1      │
    #   # │ 2   ┆ 2      │
    #   # │ 3   ┆ 1      │
    #   # └─────┴────────┘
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
      DataFrame._from_rbdf(
        self._s.value_counts(
          sort, parallel, name, normalize
        )
      )
    end

    # Return a count of the unique values in the order of appearance.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("id", ["a", "b", "b", "c", "c", "c"])
    #   s.unique_counts
    #   # =>
    #   # shape: (3,)
    #   # Series: 'id' [u32]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    def unique_counts
      super
    end

    # Computes the entropy.
    #
    # Uses the formula `-sum(pk * log(pk)` where `pk` are discrete probabilities.
    #
    # @param base [Float]
    #   Given base, defaults to `e`
    # @param normalize [Boolean]
    #   Normalize pk if it doesn't sum to 1.
    #
    # @return [Float, nil]
    #
    # @example
    #   a = Polars::Series.new([0.99, 0.005, 0.005])
    #   a.entropy(normalize: true)
    #   # => 0.06293300616044681
    #
    # @example
    #   b = Polars::Series.new([0.65, 0.10, 0.25])
    #   b.entropy(normalize: true)
    #   # => 0.8568409950394724
    def entropy(base: Math::E, normalize: true)
      Polars.select(Polars.lit(self).entropy(base: base, normalize: normalize)).to_series[0]
    end

    # Run an expression over a sliding window that increases `1` slot every iteration.
    #
    # @param expr [Expr]
    #   Expression to evaluate
    # @param min_samples [Integer]
    #   Number of valid values there should be in the window before the expression
    #   is evaluated. valid values = `length - null_count`
    #
    # @return [Series]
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
    #   s = Polars::Series.new("values", [1, 2, 3, 4, 5])
    #   s.cumulative_eval(Polars.element.first - Polars.element.last ** 2)
    #   # =>
    #   # shape: (5,)
    #   # Series: 'values' [i64]
    #   # [
    #   #         0
    #   #         -3
    #   #         -8
    #   #         -15
    #   #         -24
    #   # ]
    def cumulative_eval(expr, min_samples: 1)
      super
    end

    # Return a copy of the Series with a new alias/name.
    #
    # @param name [String]
    #   New name.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.alias("b")
    #   # =>
    #   # shape: (3,)
    #   # Series: 'b' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    def alias(name)
      s = dup
      s._s.rename(name)
      s
    end

    # Rename this Series.
    #
    # @param name [String]
    #   New name.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.rename("b")
    #   # =>
    #   # shape: (3,)
    #   # Series: 'b' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    def rename(name)
      self.alias(name)
    end

    # Get the length of each individual chunk.
    #
    # @return [Array]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s2 = Polars::Series.new("b", [4, 5, 6])
    #
    # @example Concatenate Series with rechunk: true
    #   Polars.concat([s, s2], rechunk: true).chunk_lengths
    #   # => [6]
    #
    # @example Concatenate Series with rechunk: false
    #   Polars.concat([s, s2], rechunk: false).chunk_lengths
    #   # => [3, 3]
    def chunk_lengths
      _s.chunk_lengths
    end

    # Get the number of chunks that this Series contains.
    #
    # @return [Integer]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s2 = Polars::Series.new("b", [4, 5, 6])
    #
    # @example Concatenate Series with rechunk: true
    #   Polars.concat([s, s2], rechunk: true).n_chunks
    #   # => 1
    #
    # @example Concatenate Series with rechunk: false
    #   Polars.concat([s, s2], rechunk: false).n_chunks
    #   # => 2
    def n_chunks
      _s.n_chunks
    end

    # Get an array with the cumulative sum computed at every element.
    #
    # @param reverse [Boolean]
    #   reverse the operation.
    #
    # @return [Series]
    #
    # @note
    #   Dtypes in \\\\{Int8, UInt8, Int16, UInt16} are cast to
    #   Int64 before summing to prevent overflow issues.
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.cum_sum
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         3
    #   #         6
    #   # ]
    def cum_sum(reverse: false)
      super
    end

    # Return the cumulative count of the non-null values in the column.
    #
    # @param reverse [Boolean]
    #   Reverse the operation.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new(["x", "k", nil, "d"])
    #   s.cum_count
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [u32]
    #   # [
    #   #         1
    #   #         2
    #   #         2
    #   #         3
    #   # ]
    def cum_count(reverse: false)
      super
    end

    # Get an array with the cumulative min computed at every element.
    #
    # @param reverse [Boolean]
    #   reverse the operation.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [3, 5, 1])
    #   s.cum_min
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         3
    #   #         3
    #   #         1
    #   # ]
    def cum_min(reverse: false)
      super
    end

    # Get an array with the cumulative max computed at every element.
    #
    # @param reverse [Boolean]
    #   reverse the operation.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [3, 5, 1])
    #   s.cum_max
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         3
    #   #         5
    #   #         5
    #   # ]
    def cum_max(reverse: false)
      super
    end

    # Get an array with the cumulative product computed at every element.
    #
    # @param reverse [Boolean]
    #   reverse the operation.
    #
    # @return [Series]
    #
    # @note
    #   Dtypes in \\\\{Int8, UInt8, Int16, UInt16} are cast to
    #   Int64 before summing to prevent overflow issues.
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.cum_prod
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         6
    #   # ]
    def cum_prod(reverse: false)
      super
    end

    # Get a slice of this Series.
    #
    # @param offset [Integer]
    #   Start index. Negative indexing is supported.
    # @param length [Integer, nil]
    #   Length of the slice. If set to `nil`, all rows starting at the offset
    #   will be selected.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3, 4])
    #   s.slice(1, 2)
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         2
    #   #         3
    #   # ]
    def slice(offset, length = nil)
      self.class._from_rbseries(_s.slice(offset, length))
    end

    # Append a Series to this one.
    #
    # @param other [Series]
    #   Series to append.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s2 = Polars::Series.new("b", [4, 5, 6])
    #   s.append(s2)
    #   # =>
    #   # shape: (6,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         4
    #   #         5
    #   #         6
    #   # ]
    def append(other)
      Utils.require_same_type(self, other)
      _s.append(other._s)
      self
    end

    # Extend the memory backed by this Series with the values from another.
    #
    # Different from `append`, which adds the chunks from `other` to the chunks of
    # this series, `extend` appends the data from `other` to the underlying memory
    # locations and thus may cause a reallocation (which is expensive).
    #
    # If this does `not` cause a reallocation, the resulting data structure will not
    # have any extra chunks and thus will yield faster queries.
    #
    # Prefer `extend` over `append` when you want to do a query after a single
    # append. For instance, during online operations where you add `n` rows
    # and rerun a query.
    #
    # Prefer `append` over `extend` when you want to append many times
    # before doing a query. For instance, when you read in multiple files and want
    # to store them in a single `Series`. In the latter case, finish the sequence
    # of `append` operations with a `rechunk`.
    #
    # @param other [Series]
    #   Series to extend the series with.
    #
    # @return [Series]
    #
    # @note
    #   This method modifies the series in-place. The series is returned for
    #   convenience only.
    #
    # @example
    #   a = Polars::Series.new("a", [1, 2, 3])
    #   b = Polars::Series.new("b", [4, 5])
    #   a.extend(b)
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         4
    #   #         5
    #   # ]
    #
    # @example The resulting series will consist of a single chunk.
    #   a.n_chunks
    #   # => 1
    def extend(other)
      Utils.require_same_type(self, other)
      _s.extend(other._s)
      self
    end

    # Filter elements by a boolean mask.
    #
    # @param predicate [Series, Array]
    #   Boolean mask.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   mask = Polars::Series.new("", [true, false, true])
    #   s.filter(mask)
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         3
    #   # ]
    def filter(predicate)
      if predicate.is_a?(::Array)
        predicate = Series.new("", predicate)
      end
      Utils.wrap_s(_s.filter(predicate._s))
    end

    # Get the first `n` rows.
    #
    # @param n [Integer]
    #   Number of rows to return.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.head(2)
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   # ]
    def head(n = 10)
      if n < 0
        n = [0, len + n].max
      end
      self.class._from_rbseries(_s.head(n))
    end

    # Get the last `n` rows.
    #
    # @param n [Integer]
    #   Number of rows to return.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.tail(2)
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         2
    #   #         3
    #   # ]
    def tail(n = 10)
      if n < 0
        n = [0, len + n].max
      end
      self.class._from_rbseries(_s.tail(n))
    end

    # Get the first `n` rows.
    #
    # Alias for {#head}.
    #
    # @param n [Integer]
    #   Number of rows to return.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.limit(2)
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   # ]
    def limit(n = 10)
      head(n)
    end

    # Take every nth value in the Series and return as new Series.
    #
    # @param n [Integer]
    #   Gather every *n*-th row.
    # @param offset [Integer]
    #   Start the row index at this offset.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3, 4])
    #   s.gather_every(2)
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         3
    #   # ]
    #
    # @example
    #   s.gather_every(2, 1)
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         2
    #   #         4
    #   # ]
    def gather_every(n, offset = 0)
      super
    end

    # Execute a SQL query against the Series.
    #
    # @note
    #   This functionality is considered **unstable**, although it is close to
    #   being considered stable. It may be changed at any point without it being
    #   considered a breaking change.
    #
    # @param query [String]
    #   SQL query to execute.
    # @param table_name [String]
    #   Optionally provide an explicit name for the table that represents the
    #   calling frame (defaults to "self").
    # @param params [Object]
    #   The values of the query parameters; see `DataFrame#sql`.
    #
    # @return [DataFrame]
    #
    # @note
    #   * The calling Series is automatically registered as a table in the SQLContext
    #     under the name "self". If you want access to the DataFrames, LazyFrames, and
    #     other Series found in the current globals, use :meth:`pl.sql <polars.sql>`.
    #   * More control over registration and execution behaviour is available by
    #     using the :class:`SQLContext` object.
    #   * The SQL query executes in lazy mode before being collected and returned
    #     as a DataFrame.
    #   * It is recommended to name your Series for use with SQL, otherwise the default
    #     Series name (an empty string) is used; while `""` is valid, it is awkward.
    #
    # @example Query the Series using SQL:
    #   s = Polars::Series.new(
    #     "dt",
    #     [Date.new(1999, 12, 31), Date.new(2099, 2, 14), Date.new(2026, 3, 5)]
    #   )
    #   s.sql("
    #     SELECT
    #       EXTRACT('year',dt) AS y,
    #       EXTRACT('month',dt) AS m,
    #       EXTRACT('day',dt) AS d,
    #     FROM self
    #     WHERE dt > '2020-01-01'
    #     ORDER BY dt DESC
    #   ")
    #   # =>
    #   # shape: (2, 3)
    #   # ┌──────┬─────┬─────┐
    #   # │ y    ┆ m   ┆ d   │
    #   # │ ---  ┆ --- ┆ --- │
    #   # │ i32  ┆ i8  ┆ i8  │
    #   # ╞══════╪═════╪═════╡
    #   # │ 2099 ┆ 2   ┆ 14  │
    #   # │ 2026 ┆ 3   ┆ 5   │
    #   # └──────┴─────┴─────┘
    #
    # @example While you can refer to an unnamed Series column using the default empty string, it is not recommended:
    #   s = Polars::Series.new([1, 2, 3])
    #   s.sql('SELECT "" AS x, "" * 2 AS "2x" FROM self')
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────┬─────┐
    #   # │ x   ┆ 2x  │
    #   # │ --- ┆ --- │
    #   # │ i64 ┆ i64 │
    #   # ╞═════╪═════╡
    #   # │ 1   ┆ 2   │
    #   # │ 2   ┆ 4   │
    #   # │ 3   ┆ 6   │
    #   # └─────┴─────┘
    def sql(query, table_name: "self", params: nil)
      to_frame.sql(query, table_name: table_name, params: params)
    end

    # Sort this Series.
    #
    # @param descending [Boolean]
    #   Reverse sort.
    # @param nulls_last [Boolean]
    #   Place null values last instead of first.
    # @param multithreaded [Boolean]
    #   Sort using multiple threads.
    # @param in_place [Boolean]
    #   Sort in place.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 3, 4, 2])
    #   s.sort
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         4
    #   # ]
    #   s.sort(descending: true)
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         4
    #   #         3
    #   #         2
    #   #         1
    #   # ]
    def sort(descending: false, nulls_last: false, multithreaded: true, in_place: false)
      if in_place
        self._s = _s.sort(descending, nulls_last, multithreaded)
        self
      else
        Utils.wrap_s(_s.sort(descending, nulls_last, multithreaded))
      end
    end

    # Return the `k` largest elements.
    #
    # @param k [Integer]
    #   Number of elements to return.
    #
    # @return [Boolean]
    #
    # @example
    #   s = Polars::Series.new("a", [2, 5, 1, 4, 3])
    #   s.top_k(k: 3)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         5
    #   #         4
    #   #         3
    #   # ]
    def top_k(k: 5)
      super
    end

    # Return the `k` largest elements of the `by` column.
    #
    # Non-null elements are always preferred over null elements, regardless of
    # the value of `reverse`. The output is not guaranteed to be in any
    # particular order, call `sort` after this function if you wish the
    # output to be sorted.
    #
    # @param by [Object]
    #   Column used to determine the largest elements.
    #   Accepts expression input. Strings are parsed as column names.
    # @param k [Integer]
    #   Number of elements to return.
    # @param reverse [Object]
    #   Consider the `k` smallest elements of the `by` column (instead of the `k`
    #   largest). This can be specified per column by passing an array of
    #   booleans.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [2, 5, 1, 4, 3])
    #   s.top_k_by("a", k: 3)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         5
    #   #         4
    #   #         3
    #   # ]
    def top_k_by(
      by,
      k: 5,
      reverse: false
    )
      super
    end

    # Return the `k` smallest elements.
    #
    # @param k [Integer]
    #   Number of elements to return.
    #
    # @return [Boolean]
    #
    # @example
    #   s = Polars::Series.new("a", [2, 5, 1, 4, 3])
    #   s.bottom_k(k: 3)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    def bottom_k(k: 5)
      super
    end

    # Return the `k` smallest elements of the `by` column.
    #
    # Non-null elements are always preferred over null elements, regardless of
    # the value of `reverse`. The output is not guaranteed to be in any
    # particular order, call `sort` after this function if you wish the
    # output to be sorted.
    #
    # @param by [Object]
    #   Column used to determine the smallest elements.
    #   Accepts expression input. Strings are parsed as column names.
    # @param k [Integer]
    #   Number of elements to return.
    # @param reverse [Object]
    #   Consider the `k` largest elements of the `by` column( (instead of the `k`
    #   smallest). This can be specified per column by passing an array of
    #   booleans.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [2, 5, 1, 4, 3])
    #   s.bottom_k_by("a", k: 3)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    def bottom_k_by(
      by,
      k: 5,
      reverse: false
    )
      super
    end

    # Get the index values that would sort this Series.
    #
    # @param descending [Boolean]
    #   Sort in reverse (descending) order.
    # @param nulls_last [Boolean]
    #   Place null values last instead of first.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [5, 3, 4, 1, 2])
    #   s.arg_sort
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [u32]
    #   # [
    #   #         3
    #   #         4
    #   #         1
    #   #         2
    #   #         0
    #   # ]
    def arg_sort(descending: false, nulls_last: false)
      super
    end

    # Get unique index as Series.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 2, 3])
    #   s.arg_unique
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [u32]
    #   # [
    #   #         0
    #   #         1
    #   #         3
    #   # ]
    def arg_unique
      super
    end

    # Get the index of the minimal value.
    #
    # @return [Integer, nil]
    #
    # @example
    #   s = Polars::Series.new("a", [3, 2, 1])
    #   s.arg_min
    #   # => 2
    def arg_min
      _s.arg_min
    end

    # Get the index of the maximal value.
    #
    # @return [Integer, nil]
    #
    # @example
    #   s = Polars::Series.new("a", [3, 2, 1])
    #   s.arg_max
    #   # => 0
    def arg_max
      _s.arg_max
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
    # @return [Integer]
    #
    # @example
    #   s = Polars::Series.new("set", [1, 2, 3, 4, 4, 5, 6, 7])
    #   s.search_sorted(4)
    #   # => 3
    #
    # @example
    #   s.search_sorted(4, side: "left")
    #   # => 3
    #
    # @example
    #   s.search_sorted(4, side: "right")
    #   # => 5
    #
    # @example
    #   s.search_sorted([1, 4, 5])
    #   # =>
    #   # shape: (3,)
    #   # Series: 'set' [u32]
    #   # [
    #   #         0
    #   #         3
    #   #         5
    #   # ]
    #
    # @example
    #   s.search_sorted([1, 4, 5], side: "left")
    #   # =>
    #   # shape: (3,)
    #   # Series: 'set' [u32]
    #   # [
    #   #         0
    #   #         3
    #   #         5
    #   # ]
    #
    # @example
    #   s.search_sorted([1, 4, 5], side: "right")
    #   # =>
    #   # shape: (3,)
    #   # Series: 'set' [u32]
    #   # [
    #   #         1
    #   #         5
    #   #         6
    #   # ]
    def search_sorted(element, side: "any", descending: false)
      if element.is_a?(Integer) || element.is_a?(Float)
        return Polars.select(Polars.lit(self).search_sorted(element, side: side, descending: descending)).item
      end
      element = Series.new(element)
      Polars.select(Polars.lit(self).search_sorted(element, side: side, descending: descending)).to_series
    end

    # Get unique elements in series.
    #
    # @param maintain_order [Boolean]
    #   Maintain order of data. This requires more work.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 2, 3])
    #   s.unique.sort
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    def unique(maintain_order: false)
      super
    end
    alias_method :uniq, :unique

    # Take values by index.
    #
    # @param indices [Array]
    #   Index location used for selection.
    # @param null_on_oob [Boolean]
    #   Behavior if an index is out of bounds:
    #
    #   - true  -> set the result to null
    #   - false -> raise an error
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3, 4])
    #   s.gather([1, 3])
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         2
    #   #         4
    #   # ]
    def gather(indices, null_on_oob: false)
      super
    end

    # Count the null values in this Series.
    #
    # @return [Integer]
    #
    # @example
    #   s = Polars::Series.new([1, nil, nil])
    #   s.null_count
    #   # => 2
    def null_count
      _s.null_count
    end

    # Return `true` if the Series has a validity bitmask.
    #
    # If there is none, it means that there are no null values.
    # Use this to swiftly assert a Series does not have null values.
    #
    # @return [Boolean]
    #
    # @example
    #   s = Polars::Series.new([1, 2, nil])
    #   s.has_nulls
    #   # => true
    #
    # @example
    #   s[...2].has_nulls
    #   # => false
    def has_nulls
      _s.has_nulls
    end

    # Check if the Series is empty.
    #
    # @param ignore_nulls [Boolean]
    #   If true a series containing only nulls will also be considered empty.
    #   The default is false.
    #
    # @return [Boolean]
    #
    # @example
    #   s = Polars::Series.new("a", [])
    #   s.is_empty
    #   # => true
    def is_empty(ignore_nulls: false)
      if ignore_nulls
        msg = "the `ignore_nulls` parameter of `Series.is_empty()` is considered unstable."
        Utils.issue_unstable_warning(msg)
      end

      _s.is_empty(ignore_nulls: ignore_nulls)
    end
    alias_method :empty?, :is_empty

    # Check if the Series is sorted.
    #
    # @param descending [Boolean]
    #   Check if the Series is sorted in descending order
    # @param nulls_last [Boolean]
    #   Set nulls at the end of the Series in sorted check.
    #
    # @return [Boolean]
    #
    # @example
    #   s = Polars::Series.new([1, 3, 2])
    #   s.is_sorted
    #   # => false
    #
    # @example
    #   s = Polars::Series.new([3, 2, 1])
    #   s.is_sorted(descending: true)
    #   # => true
    def is_sorted(descending: false, nulls_last: false)
      _s.is_sorted(descending, nulls_last)
    end
    alias_method :sorted?, :is_sorted

    # Negate a boolean Series.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [true, false, false])
    #   s.not_
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         false
    #   #         true
    #   #         true
    #   # ]
    def not_
      self.class._from_rbseries(_s.not_)
    end

    # Returns a boolean Series indicating which values are null.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, 3.0, nil])
    #   s.is_null
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         false
    #   #         false
    #   #         false
    #   #         true
    #   # ]
    def is_null
      super
    end

    # Returns a boolean Series indicating which values are not null.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, 3.0, nil])
    #   s.is_not_null
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         true
    #   #         true
    #   #         true
    #   #         false
    #   # ]
    def is_not_null
      super
    end

    # Returns a boolean Series indicating which values are finite.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, Float::INFINITY])
    #   s.is_finite
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         true
    #   #         true
    #   #         false
    #   # ]
    def is_finite
      super
    end

    # Returns a boolean Series indicating which values are infinite.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, Float::INFINITY])
    #   s.is_infinite
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         false
    #   #         false
    #   #         true
    #   # ]
    def is_infinite
      super
    end

    # Returns a boolean Series indicating which values are NaN.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, 3.0, Float::NAN])
    #   s.is_nan
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         false
    #   #         false
    #   #         false
    #   #         true
    #   # ]
    def is_nan
      super
    end

    # Returns a boolean Series indicating which values are not NaN.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, 3.0, Float::NAN])
    #   s.is_not_nan
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         true
    #   #         true
    #   #         true
    #   #         false
    #   # ]
    def is_not_nan
      super
    end

    # Check if elements of this Series are in the other Series.
    #
    # @param nulls_equal [Boolean]
    #   If true, treat null as a distinct value. Null values will not propagate.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [[1, 2, 3]])
    #   s2 = Polars::Series.new("b", [2, 4, nil])
    #   s2.is_in(s)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'b' [bool]
    #   # [
    #   #         true
    #   #         false
    #   #         null
    #   # ]
    #
    # @example
    #   s2.is_in(s, nulls_equal: true)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'b' [bool]
    #   # [
    #   #         true
    #   #         false
    #   #         false
    #   # ]
    #
    # @example
    #   sets = Polars::Series.new("sets", [[1, 2, 3], [1, 2], [9, 10]])
    #   # =>
    #   # shape: (3,)
    #   # Series: 'sets' [list[i64]]
    #   # [
    #   #         [1, 2, 3]
    #   #         [1, 2]
    #   #         [9, 10]
    #   # ]
    #
    # @example
    #   optional_members = Polars::Series.new("optional_members", [1, 2, 3])
    #   # =>
    #   # shape: (3,)
    #   # Series: 'optional_members' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    #
    # @example
    #   optional_members.is_in(sets)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'optional_members' [bool]
    #   # [
    #   #         true
    #   #         true
    #   #         false
    #   # ]
    def is_in(other, nulls_equal: false)
      super
    end
    alias_method :in?, :is_in

    # Get index values where Boolean Series evaluate `true`.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   (s == 2).arg_true
    #   # =>
    #   # shape: (1,)
    #   # Series: 'a' [u32]
    #   # [
    #   #         1
    #   # ]
    def arg_true
      Polars.arg_where(self, eager: true)
    end

    # Get mask of all unique values.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 2, 3])
    #   s.is_unique
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         true
    #   #         false
    #   #         false
    #   #         true
    #   # ]
    def is_unique
      super
    end

    # Get a mask of the first unique value.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, 1, 2, 3, 2])
    #   s.is_first_distinct
    #   # =>
    #   # shape: (5,)
    #   # Series: '' [bool]
    #   # [
    #   #         true
    #   #         false
    #   #         true
    #   #         true
    #   #         false
    #   # ]
    def is_first_distinct
      super
    end

    # Return a boolean mask indicating the last occurrence of each distinct value.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, 1, 2, 3, 2])
    #   s.is_last_distinct
    #   # =>
    #   # shape: (5,)
    #   # Series: '' [bool]
    #   # [
    #   #         false
    #   #         true
    #   #         false
    #   #         true
    #   #         true
    #   # ]
    def is_last_distinct
      super
    end

    # Get mask of all duplicated values.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 2, 3])
    #   s.is_duplicated
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         false
    #   #         true
    #   #         true
    #   #         false
    #   # ]
    def is_duplicated
      super
    end

    # Explode a list or utf8 Series.
    #
    # This means that every item is expanded to a new row.
    #
    # @param empty_as_null [Boolean]
    #   Explode an empty list into a `null`.
    # @param keep_nulls [Boolean]
    #   Explode a `null` list into a `null`.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [[1, 2], [3, 4], [9, 10]])
    #   s.explode(empty_as_null: false)
    #   # =>
    #   # shape: (6,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         4
    #   #         9
    #   #         10
    #   # ]
    def explode(empty_as_null: true, keep_nulls: true)
      super
    end

    # Check if series is equal with another Series.
    #
    # @param other [Series]
    #   Series to compare with.
    # @param check_dtypes [Boolean]
    #   Require data types to match.
    # @param check_names [Boolean]
    #   Require names to match.
    # @param null_equal [Boolean]
    #   Consider null values as equal.
    #
    # @return [Boolean]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s2 = Polars::Series.new("b", [4, 5, 6])
    #   s.equals(s)
    #   # => true
    #   s.equals(s2)
    #   # => false
    def equals(other, check_dtypes: false, check_names: false, null_equal: true)
      _s.equals(other._s, check_dtypes, check_names, null_equal)
    end

    # Return the number of elements in the Series.
    #
    # @return [Integer]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, nil])
    #   s.count
    #   # => 2
    def count
      len - null_count
    end

    # Return the number of elements in the Series.
    #
    # @return [Integer]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, nil])
    #   s.len
    #   # => 3
    def len
      _s.len
    end
    alias_method :length, :len
    alias_method :size, :len

    # Cast between data types.
    #
    # @param dtype [Object]
    #   DataType to cast to
    # @param strict [Boolean]
    #   Throw an error if a cast could not be done for instance due to an overflow
    # @param wrap_numerical [Boolean]
    #   If true numeric casts wrap overflowing values instead of
    #   marking the cast as invalid.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [true, false, true])
    #   s.cast(Polars::UInt32)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [u32]
    #   # [
    #   #         1
    #   #         0
    #   #         1
    #   # ]
    def cast(dtype, strict: true, wrap_numerical: false)
      dtype = Utils.parse_into_dtype(dtype)
      self.class._from_rbseries(_s.cast(dtype, strict, wrap_numerical))
    end

    # Cast to physical representation of the logical dtype.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("values", ["a", nil, "x", "a"])
    #   s.cast(Polars::Categorical).to_physical
    #   # =>
    #   # shape: (4,)
    #   # Series: 'values' [u32]
    #   # [
    #   #         0
    #   #         null
    #   #         1
    #   #         0
    #   # ]
    def to_physical
      super
    end

    # Convert this Series to a Ruby Array. This operation clones data.
    #
    # @return [Array]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.to_a
    #   # => [1, 2, 3]
    def to_a
      _s.to_a
    end

    # Create a single chunk of memory for this Series.
    #
    # @param in_place [Boolean]
    #   In place or not.
    #
    # @return [Series]
    #
    # @example
    #   s1 = Polars::Series.new("a", [1, 2, 3])
    #   s1.n_chunks
    #   # => 1
    #
    # @example
    #   s2 = Polars::Series.new("a", [4, 5, 6])
    #   s = Polars.concat([s1, s2], rechunk: false)
    #   s.n_chunks
    #   # => 2
    #
    # @example
    #   s.rechunk(in_place: true)
    #   # =>
    #   # shape: (6,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         4
    #   #         5
    #   #         6
    #   # ]
    #
    # @example
    #   s.n_chunks
    #   # => 1
    def rechunk(in_place: false)
      opt_s = _s.rechunk(in_place)
      in_place ? self : Utils.wrap_s(opt_s)
    end

    # Return Series in reverse order.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3], dtype: Polars::Int8)
    #   s.reverse
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i8]
    #   # [
    #   #         3
    #   #         2
    #   #         1
    #   # ]
    def reverse
      super
    end

    # Get a boolean mask of the values that are between the given lower/upper bounds.
    #
    # @param lower_bound [Object]
    #   Lower bound value. Accepts expression input. Non-expression inputs
    #   (including strings) are parsed as literals.
    # @param upper_bound [Object]
    #   Upper bound value. Accepts expression input. Non-expression inputs
    #   (including strings) are parsed as literals.
    # @param closed ['both', 'left', 'right', 'none']
    #   Define which sides of the interval are closed (inclusive).
    #
    # @return [Series]
    #
    # @note
    #   If the value of the `lower_bound` is greater than that of the `upper_bound`
    #   then the result will be false, as no value can satisfy the condition.
    #
    # @example
    #   s = Polars::Series.new("num", [1, 2, 3, 4, 5])
    #   s.is_between(2, 4)
    #   # =>
    #   # shape: (5,)
    #   # Series: 'num' [bool]
    #   # [
    #   #         false
    #   #         true
    #   #         true
    #   #         true
    #   #         false
    #   # ]
    #
    # @example Use the `closed` argument to include or exclude the values at the bounds:
    #   s.is_between(2, 4, closed: "left")
    #   # =>
    #   # shape: (5,)
    #   # Series: 'num' [bool]
    #   # [
    #   #         false
    #   #         true
    #   #         true
    #   #         false
    #   #         false
    #   # ]
    #
    # @example You can also use strings as well as numeric/temporal values:
    #   s = Polars::Series.new("s", ["a", "b", "c", "d", "e"])
    #   s.is_between("b", "d", closed: "both")
    #   # =>
    #   # shape: (5,)
    #   # Series: 's' [bool]
    #   # [
    #   #         false
    #   #         true
    #   #         true
    #   #         true
    #   #         false
    #   # ]
    def is_between(
      lower_bound,
      upper_bound,
      closed: "both"
    )
      if closed == "none"
        out = (self > lower_bound) & (self < upper_bound)
      elsif closed == "both"
        out = (self >= lower_bound) & (self <= upper_bound)
      elsif closed == "right"
        out = (self > lower_bound) & (self <= upper_bound)
      elsif closed == "left"
        out = (self >= lower_bound) & (self < upper_bound)
      end

      if out.is_a?(Expr)
        out = F.select(out).to_series
      end

      out
    end

    # Get a boolean mask of the values being close to the other values.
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
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("s", [1.0, 1.2, 1.4, 1.45, 1.6])
    #   s.is_close(1.4, abs_tol: 0.1)
    #   # =>
    #   # shape: (5,)
    #   # Series: 's' [bool]
    #   # [
    #   #         false
    #   #         false
    #   #         true
    #   #         true
    #   #         false
    #   # ]
    def is_close(
      other,
      abs_tol: 0.0,
      rel_tol: 1.0e-09,
      nans_equal: false
    )
      F.select(
        F.lit(self).is_close(
          other, abs_tol: abs_tol, rel_tol: rel_tol, nans_equal: nans_equal
        )
      ).to_series
    end

    # Convert this Series to a Numo array. This operation clones data but is completely safe.
    #
    # @return [Numo::NArray]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.to_numo
    #   # =>
    #   # Numo::Int64#shape=[3]
    #   # [1, 2, 3]
    def to_numo
      require "numo/narray"

      if dtype.temporal?
        Numo::RObject.cast(to_a)
      else
        _s.to_numo
      end
    end

    # Return the underlying Arrow array.
    #
    # @return [Nanoarrow::Array]
    def to_arrow
      require "nanoarrow"

      Nanoarrow::Array.new(self)
    end

    # Set masked values.
    #
    # @param filter [Series]
    #   Boolean mask.
    # @param value [Object]
    #   Value with which to replace the masked values.
    #
    # @return [Series]
    #
    # @note
    #   Use of this function is frequently an anti-pattern, as it can
    #   block optimization (predicate pushdown, etc). Consider using
    #   `Polars.when(predicate).then(value).otherwise(self)` instead.
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.set(s == 2, 10)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         10
    #   #         3
    #   # ]
    def set(filter, value)
      Utils.wrap_s(_s.send("set_with_mask_#{DTYPE_TO_FFINAME.fetch(dtype.class)}", filter._s, value))
    end

    # Set values at the index locations.
    #
    # @param indices [Object]
    #   Integers representing the index locations.
    # @param values [Object]
    #   Replacement values.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.scatter(1, 10)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         10
    #   #         3
    #   # ]
    def scatter(indices, values)
      if indices.is_a?(Integer)
        indices = [indices]
      end
      if indices.length == 0
        return self
      end

      indices = Series.new("", indices)
      if values.is_a?(Integer) || values.is_a?(Float) || Utils.bool?(values) || values.is_a?(::String) || values.nil?
        values = Series.new("", [values])

        # if we need to set more than a single value, we extend it
        if indices.length > 0
          values = values.extend_constant(values[0], indices.length - 1)
        end
      elsif !values.is_a?(Series)
        values = Series.new("", values)
      end
      _s.scatter(indices._s, values._s)
      self
    end

    # Get the index of the first occurrence of a value, or `nil` if it's not found.
    #
    # @param element [Object]
    #   Value to find.
    #
    # @return [Object]
    #
    # @example
    #   s = Polars::Series.new("a", [1, nil, 17])
    #   s.index_of(17)
    #   # => 2
    #
    # @example
    #   s.index_of(nil) # search for a null
    #   # => 1
    #
    # @example
    #   s.index_of(55).nil?
    #   # => true
    def index_of(element)
      F.select(F.lit(self).index_of(element)).item
    end

    # Create an empty copy of the current Series.
    #
    # The copy has identical name/dtype but no data.
    #
    # @param n [Integer]
    #   Number of (empty) elements to return in the cleared frame.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [nil, true, false])
    #   s.clear
    #   # =>
    #   # shape: (0,)
    #   # Series: 'a' [bool]
    #   # [
    #   # ]
    #
    # @example
    #   s.clear(n: 2)
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         null
    #   #         null
    #   # ]
    def clear(n: 0)
      if n < 0
        msg = "`n` should be greater than or equal to 0, got #{n}"
        raise ArgumentError, msg
      end
      # faster path
      if n == 0
        return self.class._from_rbseries(_s.clear)
      end
      s = len > 0 ? self.class.new(name, [], dtype: dtype) : clone
      n > 0 ? s.extend_constant(nil, n) : s
    end

    # clone handled by initialize_copy

    # Fill floating point NaN value with a fill value.
    #
    # @param value [Object]
    #   Value used to fill nan values.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, 3.0, Float::NAN])
    #   s.fill_nan(0)
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.0
    #   #         2.0
    #   #         3.0
    #   #         0.0
    #   # ]
    def fill_nan(value)
      super
    end

    # Fill null values using the specified value or strategy.
    #
    # @param value [Object]
    #   Value used to fill null values.
    # @param strategy [nil, "forward", "backward", "min", "max", "mean", "zero", "one"]
    #   Strategy used to fill null values.
    # @param limit
    #   Number of consecutive null values to fill when using the "forward" or
    #   "backward" strategy.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3, nil])
    #   s.fill_null(strategy: "forward")
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         3
    #   # ]
    #
    # @example
    #   s.fill_null(strategy: "min")
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         1
    #   # ]
    #
    # @example
    #   s = Polars::Series.new("b", ["x", nil, "z"])
    #   s.fill_null(Polars.lit(""))
    #   # =>
    #   # shape: (3,)
    #   # Series: 'b' [str]
    #   # [
    #   #         "x"
    #   #         ""
    #   #         "z"
    #   # ]
    def fill_null(value = nil, strategy: nil, limit: nil)
      super
    end

    # Fill missing values with the next non-null value.
    #
    # This is an alias of `.fill_null(strategy: "backward")`.
    #
    # @param limit [Integer]
    #   The number of consecutive null values to backward fill.
    #
    # @return [Series]
    def backward_fill(limit: nil)
      fill_null(strategy: "backward", limit: limit)
    end

    # Fill missing values with the next non-null value.
    #
    # This is an alias of `.fill_null(strategy: "forward")`.
    #
    # @param limit [Integer]
    #   The number of consecutive null values to forward fill.
    #
    # @return [Series]
    def forward_fill(limit: nil)
      fill_null(strategy: "forward", limit: limit)
    end

    # Rounds down to the nearest integer value.
    #
    # Only works on floating point Series.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.12345, 2.56789, 3.901234])
    #   s.floor
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.0
    #   #         2.0
    #   #         3.0
    #   # ]
    def floor
      Utils.wrap_s(_s.floor)
    end

    # Rounds up to the nearest integer value.
    #
    # Only works on floating point Series.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.12345, 2.56789, 3.901234])
    #   s.ceil
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         2.0
    #   #         3.0
    #   #         4.0
    #   # ]
    def ceil
      super
    end

    # Truncate numeric data toward zero to `decimals` number of decimal places.
    #
    # @param decimals [Integer]
    #   Number of decimal places to truncate to.
    #
    # @return [Series]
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
    #   data (dates/datetimes), use :func:`Series.dt.truncate` instead.
    #
    # @example
    #   s = Polars::Series.new("a", [1.12345, 2.56789, 3.991234])
    #   s.truncate(2)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.12
    #   #         2.56
    #   #         3.99
    #   # ]
    #
    # @example
    #   s = Polars::Series.new("a", [-1.78, 2.56, -3.99])
    #   s.truncate(0)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         -1.0
    #   #         2.0
    #   #         -3.0
    #   # ]
    def truncate(decimals = 0)
      super
    end

    # Round underlying floating point data by `decimals` digits.
    #
    # The default rounding mode is "half to even" (also known as "bankers' rounding").
    #
    # @param decimals [Integer]
    #   Number of decimals to round by.
    # @param mode ['half_to_even', 'half_away_from_zero']
    #   Rounding mode.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.12345, 2.56789, 3.901234])
    #   s.round(2)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.12
    #   #         2.57
    #   #         3.9
    #   # ]
    def round(decimals = 0, mode: "half_to_even")
      super
    end

    # Round to a number of significant figures.
    #
    # @param digits [Integer]
    #   Number of significant figures to round to.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([0.01234, 3.333, 3450.0])
    #   s.round_sig_figs(2)
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         0.012
    #   #         3.3
    #   #         3500.0
    #   # ]
    def round_sig_figs(digits)
      super
    end

    # Compute the dot/inner product between two Series.
    #
    # @param other [Object]
    #   Series (or array) to compute dot product with.
    #
    # @return [Numeric]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s2 = Polars::Series.new("b", [4.0, 5.0, 6.0])
    #   s.dot(s2)
    #   # => 32.0
    def dot(other)
      if !other.is_a?(Series)
        other = Series.new(other)
      end
      if len != other.len
        n, m = len, other.len
        raise ArgumentError, "Series length mismatch: expected #{n}, found #{m}"
      end
      _s.dot(other._s)
    end

    # Compute the most occurring value(s).
    #
    # Can return multiple Values.
    #
    # @param maintain_order [Boolean]
    #   Maintain order of data. This requires more work.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 2, 3])
    #   s.mode
    #   # =>
    #   # shape: (1,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         2
    #   # ]
    def mode(maintain_order: false)
      super
    end

    # Compute the element-wise indication of the sign.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [-9.0, -0.0, 0.0, 4.0, nil])
    #   s.sign
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         -1.0
    #   #         -0.0
    #   #         0.0
    #   #         1.0
    #   #         null
    #   # ]
    def sign
      super
    end

    # Compute the element-wise value for the sine.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [0.0, Math::PI / 2.0, Math::PI])
    #   s.sin
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         0.0
    #   #         1.0
    #   #         1.2246e-16
    #   # ]
    def sin
      super
    end

    # Compute the element-wise value for the cosine.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [0.0, Math::PI / 2.0, Math::PI])
    #   s.cos
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.0
    #   #         6.1232e-17
    #   #         -1.0
    #   # ]
    def cos
      super
    end

    # Compute the element-wise value for the tangent.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [0.0, Math::PI / 2.0, Math::PI])
    #   s.tan
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         0.0
    #   #         1.6331e16
    #   #         -1.2246e-16
    #   # ]
    def tan
      super
    end

    # Compute the element-wise value for the cotangent.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [0.0, Math::PI / 2.0, Math::PI])
    #   s.cot
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         inf
    #   #         6.1232e-17
    #   #         -8.1656e15
    #   # ]
    def cot
      super
    end

    # Compute the element-wise value for the inverse sine.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 0.0, -1.0])
    #   s.arcsin
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.570796
    #   #         0.0
    #   #         -1.570796
    #   # ]
    def arcsin
      super
    end

    # Compute the element-wise value for the inverse cosine.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 0.0, -1.0])
    #   s.arccos
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         0.0
    #   #         1.570796
    #   #         3.141593
    #   # ]
    def arccos
      super
    end

    # Compute the element-wise value for the inverse tangent.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 0.0, -1.0])
    #   s.arctan
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         0.785398
    #   #         0.0
    #   #         -0.785398
    #   # ]
    def arctan
      super
    end

    # Compute the element-wise value for the inverse hyperbolic sine.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 0.0, -1.0])
    #   s.arcsinh
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         0.881374
    #   #         0.0
    #   #         -0.881374
    #   # ]
    def arcsinh
      super
    end

    # Compute the element-wise value for the inverse hyperbolic cosine.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [5.0, 1.0, 0.0, -1.0])
    #   s.arccosh
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         2.292432
    #   #         0.0
    #   #         NaN
    #   #         NaN
    #   # ]
    def arccosh
      super
    end

    # Compute the element-wise value for the inverse hyperbolic tangent.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [2.0, 1.0, 0.5, 0.0, -0.5, -1.0, -1.1])
    #   s.arctanh
    #   # =>
    #   # shape: (7,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         NaN
    #   #         inf
    #   #         0.549306
    #   #         0.0
    #   #         -0.549306
    #   #         -inf
    #   #         NaN
    #   # ]
    def arctanh
      super
    end

    # Compute the element-wise value for the hyperbolic sine.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 0.0, -1.0])
    #   s.sinh
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.175201
    #   #         0.0
    #   #         -1.175201
    #   # ]
    def sinh
      super
    end

    # Compute the element-wise value for the hyperbolic cosine.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 0.0, -1.0])
    #   s.cosh
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.543081
    #   #         1.0
    #   #         1.543081
    #   # ]
    def cosh
      super
    end

    # Compute the element-wise value for the hyperbolic tangent.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 0.0, -1.0])
    #   s.tanh
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         0.761594
    #   #         0.0
    #   #         -0.761594
    #   # ]
    def tanh
      super
    end

    # Apply a custom/user-defined function (UDF) over elements in this Series and
    # return a new Series.
    #
    # If the function returns another datatype, the return_dtype arg should be set,
    # otherwise the method will fail.
    #
    # @param return_dtype [Symbol]
    #   Output datatype. If none is given, the same datatype as this Series will be
    #   used.
    # @param skip_nulls [Boolean]
    #   Nulls will be skipped and not passed to the Ruby function.
    #   This is faster because Ruby can be skipped and because we call
    #   more specialized functions.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.map_elements(return_dtype: Polars::Int64) { |x| x + 10 }
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         11
    #   #         12
    #   #         13
    #   # ]
    def map_elements(return_dtype: nil, skip_nulls: true, &function)
      if return_dtype.nil?
        pl_return_dtype = nil
      else
        pl_return_dtype = Utils.parse_into_dtype(return_dtype)
      end
      Utils.wrap_s(_s.map_elements(function, pl_return_dtype, skip_nulls))
    end

    # Shift the values by a given period.
    #
    # @param n [Integer]
    #   Number of places to shift (may be negative).
    # @param fill_value [Object]
    #   Fill the resulting null values with this value. Accepts scalar expression
    #   input. Non-expression inputs are parsed as literals.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.shift(1)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         null
    #   #         1
    #   #         2
    #   # ]
    #
    # @example
    #   s.shift(-1)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         2
    #   #         3
    #   #         null
    #   # ]
    def shift(n = 1, fill_value: nil)
      super
    end

    # Take values from self or other based on the given mask.
    #
    # Where mask evaluates true, take values from self. Where mask evaluates false,
    # take values from other.
    #
    # @param mask [Series]
    #   Boolean Series.
    # @param other [Series]
    #   Series of same type.
    #
    # @return [Series]
    #
    # @example
    #   s1 = Polars::Series.new([1, 2, 3, 4, 5])
    #   s2 = Polars::Series.new([5, 4, 3, 2, 1])
    #   s1.zip_with(s1 < s2, s2)
    #   # =>
    #   # shape: (5,)
    #   # Series: '' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         2
    #   #         1
    #   # ]
    #
    # @example
    #   mask = Polars::Series.new([true, false, true, false, true])
    #   s1.zip_with(mask, s2)
    #   # =>
    #   # shape: (5,)
    #   # Series: '' [i64]
    #   # [
    #   #         1
    #   #         4
    #   #         3
    #   #         2
    #   #         5
    #   # ]
    def zip_with(mask, other)
      Utils.wrap_s(_s.zip_with(mask._s, other._s))
    end

    # Compute a rolling min based on another series.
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
    # @param by [Object]
    #   Should be `DateTime`, `Date`, `UInt64`, `UInt32`, `Int64`,
    #   or `Int32` data type (note that the integral ones require using `'i'`
    #   in `window size`).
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
    #   - 1i    (1 index count)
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
    # @return [Series]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   s = Polars::Series.new("index", 25.times.to_a)
    #   d = Polars::Series.new("date", Polars.datetime_range(start, stop, "1h", eager: true))
    #   s.rolling_min_by(d, "3h")
    #   # =>
    #   # shape: (25,)
    #   # Series: 'index' [i64]
    #   # [
    #   #         0
    #   #         0
    #   #         0
    #   #         1
    #   #         2
    #   #         …
    #   #         18
    #   #         19
    #   #         20
    #   #         21
    #   #         22
    #   # ]
    def rolling_min_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right"
    )
      super
    end

    # Apply a rolling min (moving min) over the values in this array.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [100, 200, 300, 400, 500])
    #   s.rolling_min(3)
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         null
    #   #         null
    #   #         100
    #   #         200
    #   #         300
    #   # ]
    def rolling_min(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      super
    end

    # Compute a rolling max based on another series.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # Given a `by` column `<t_0, t_1, ..., t_n>`, then `closed="right"`
    # (the default) means the windows will be:
    #
    #   - (t_0 - window_size, t_0]
    #   - (t_1 - window_size, t_1]
    #   - ...
    #   - (t_n - window_size, t_n]
    #
    # @param by [Object]
    #   Should be `DateTime`, `Date`, `UInt64`, `UInt32`, `Int64`,
    #   or `Int32` data type (note that the integral ones require using `'i'`
    #   in `window size`).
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
    #   - 1i    (1 index count)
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
    # @return [Series]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   s = Polars::Series.new("index", 25.times.to_a)
    #   d = Polars::Series.new("date", Polars.datetime_range(start, stop, "1h", eager: true))
    #   s.rolling_max_by(d, "3h")
    #   # =>
    #   # shape: (25,)
    #   # Series: 'index' [i64]
    #   # [
    #   #         0
    #   #         1
    #   #         2
    #   #         3
    #   #         4
    #   #         …
    #   #         20
    #   #         21
    #   #         22
    #   #         23
    #   #         24
    #   # ]
    def rolling_max_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right"
    )
      super
    end

    # Apply a rolling max (moving max) over the values in this array.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [100, 200, 300, 400, 500])
    #   s.rolling_max(2)
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         null
    #   #         200
    #   #         300
    #   #         400
    #   #         500
    #   # ]
    def rolling_max(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      super
    end

    # Compute a rolling mean based on another series.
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
    # @param by [Object]
    #   Should be `DateTime`, `Date`, `UInt64`, `UInt32`, `Int64`,
    #   or `Int32` data type (note that the integral ones require using `'i'`
    #   in `window size`).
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
    #   - 1i    (1 index count)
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
    # @return [Series]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   s = Polars::Series.new("index", 25.times.to_a)
    #   d = Polars::Series.new("date", Polars.datetime_range(start, stop, "1h", eager: true))
    #   s.rolling_mean_by(d, "3h")
    #   # =>
    #   # shape: (25,)
    #   # Series: 'index' [f64]
    #   # [
    #   #         0.0
    #   #         0.5
    #   #         1.0
    #   #         2.0
    #   #         3.0
    #   #         …
    #   #         19.0
    #   #         20.0
    #   #         21.0
    #   #         22.0
    #   #         23.0
    #   # ]
    def rolling_mean_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right"
    )
      super
    end

    # Apply a rolling mean (moving mean) over the values in this array.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [100, 200, 300, 400, 500])
    #   s.rolling_mean(2)
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         null
    #   #         150.0
    #   #         250.0
    #   #         350.0
    #   #         450.0
    #   # ]
    def rolling_mean(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      super
    end

    # Compute a rolling sum based on another series.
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
    # @param by [Object]
    #   Should be `DateTime`, `Date`, `UInt64`, `UInt32`, `Int64`,
    #   or `Int32` data type (note that the integral ones require using `'i'`
    #   in `window size`).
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
    #   - 1i    (1 index count)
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
    # @return [Series]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   s = Polars::Series.new("index", 25.times.to_a)
    #   d = Polars::Series.new("date", Polars.datetime_range(start, stop, "1h", eager: true))
    #   s.rolling_sum_by(d, "3h")
    #   # =>
    #   # shape: (25,)
    #   # Series: 'index' [i64]
    #   # [
    #   #         0
    #   #         1
    #   #         3
    #   #         6
    #   #         9
    #   #         …
    #   #         57
    #   #         60
    #   #         63
    #   #         66
    #   #         69
    #   # ]
    def rolling_sum_by(
      by,
      window_size,
      min_samples: 0,
      closed: "right"
    )
      super
    end

    # Apply a rolling sum (moving sum) over the values in this array.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3, 4, 5])
    #   s.rolling_sum(2)
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         null
    #   #         3
    #   #         5
    #   #         7
    #   #         9
    #   # ]
    def rolling_sum(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      super
    end

    # Compute a rolling standard deviation based on another series.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # Given a `by` column `<t_0, t_1, ..., t_n>`, then `closed="right"`
    # (the default) means the windows will be:
    #
    #   - (t_0 - window_size, t_0]
    #   - (t_1 - window_size, t_1]
    #   - ...
    #   - (t_n - window_size, t_n]
    #
    # @param by [Object]
    #   Should be `DateTime`, `Date`, `UInt64`, `UInt32`, `Int64`,
    #   or `Int32` data type (note that the integral ones require using `'i'`
    #   in `window size`).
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
    #   - 1i    (1 index count)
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
    # @return [Series]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   s = Polars::Series.new("index", 25.times.to_a)
    #   d = Polars::Series.new("date", Polars.datetime_range(start, stop, "1h", eager: true))
    #   s.rolling_std_by(d, "3h")
    #   # =>
    #   # shape: (25,)
    #   # Series: 'index' [f64]
    #   # [
    #   #         null
    #   #         0.707107
    #   #         1.0
    #   #         1.0
    #   #         1.0
    #   #         …
    #   #         1.0
    #   #         1.0
    #   #         1.0
    #   #         1.0
    #   #         1.0
    #   # ]
    def rolling_std_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right",
      ddof: 1
    )
      super
    end

    # Compute a rolling std dev.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window.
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
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, 3.0, 4.0, 6.0, 8.0])
    #   s.rolling_std(3)
    #   # =>
    #   # shape: (6,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         1.0
    #   #         1.0
    #   #         1.527525
    #   #         2.0
    #   # ]
    def rolling_std(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false,
      ddof: 1
    )
      super
    end

    # Compute a rolling variance based on another series.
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
    # @param by
    #   Should be `DateTime`, `Date`, `UInt64`, `UInt32`, `Int64`,
    #   or `Int32` data type (note that the integral ones require using `'i'`
    #   in `window size`).
    # @param window_size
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
    #   - 1i    (1 index count)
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
    # @param ddof
    #   "Delta Degrees of Freedom": The divisor for a length N window is N - ddof
    #
    # @return [Series]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   s = Polars::Series.new("index", 25.times.to_a)
    #   d = Polars::Series.new("date", Polars.datetime_range(start, stop, "1h", eager: true))
    #   s.rolling_var_by(d, "3h")
    #   # =>
    #   # shape: (25,)
    #   # Series: 'index' [f64]
    #   # [
    #   #         null
    #   #         0.5
    #   #         1.0
    #   #         1.0
    #   #         1.0
    #   #         …
    #   #         1.0
    #   #         1.0
    #   #         1.0
    #   #         1.0
    #   #         1.0
    #   # ]
    def rolling_var_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right",
      ddof: 1
    )
      super
    end

    # Compute a rolling variance.
    #
    # A window of length `window_size` will traverse the array. The values that fill
    # this window will (optionally) be multiplied with the weights given by the
    # `weight` vector. The resulting values will be aggregated to their sum.
    #
    # @param window_size [Integer]
    #   The length of the window.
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
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, 3.0, 4.0, 6.0, 8.0])
    #   s.rolling_var(3)
    #   # =>
    #   # shape: (6,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         1.0
    #   #         1.0
    #   #         2.333333
    #   #         4.0
    #   # ]
    def rolling_var(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false,
      ddof: 1
    )
      super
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
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([11.0, 2.0, 9.0, Float::NAN, 8.0])
    #   s.rolling_map(3) { |v| v.drop_nans.sum }
    #   # =>
    #   # shape: (5,)
    #   # Series: '' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         22.0
    #   #         11.0
    #   #         17.0
    #   # ]
    def rolling_map(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false,
      &function
    )
      super
    end

    # Compute a rolling median based on another series.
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
    # @param by [Object]
    #   Should be `DateTime`, `Date`, `UInt64`, `UInt32`, `Int64`,
    #   or `Int32` data type (note that the integral ones require using `'i'`
    #   in `window size`).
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
    #   - 1i    (1 index count)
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
    # @return [Series]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   s = Polars::Series.new("index", 25.times.to_a)
    #   d = Polars::Series.new("date", Polars.datetime_range(start, stop, "1h", eager: true))
    #   s.rolling_median_by(d, "3h")
    #   # =>
    #   # shape: (25,)
    #   # Series: 'index' [f64]
    #   # [
    #   #         0.0
    #   #         0.5
    #   #         1.0
    #   #         2.0
    #   #         3.0
    #   #         …
    #   #         19.0
    #   #         20.0
    #   #         21.0
    #   #         22.0
    #   #         23.0
    #   # ]
    def rolling_median_by(
      by,
      window_size,
      min_samples: 1,
      closed: "right"
    )
      super
    end

    # Compute a rolling median.
    #
    # @param window_size [Integer]
    #   The length of the window.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, 3.0, 4.0, 6.0, 8.0])
    #   s.rolling_median(3)
    #   # =>
    #   # shape: (6,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         2.0
    #   #         3.0
    #   #         4.0
    #   #         6.0
    #   # ]
    def rolling_median(
      window_size,
      weights: nil,
      min_samples: nil,
      center: false
    )
      super
    end

    # Compute a rolling quantile based on another series.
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
    # @param by [Object]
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
    # @param quantile [Float]
    #   Quantile between 0.0 and 1.0.
    # @param interpolation ['nearest', 'higher', 'lower', 'midpoint', 'linear', 'equiprobable']
    #   Interpolation method.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result.
    # @param closed ['left', 'right', 'both', 'none']
    #   Define which sides of the temporal interval are closed (inclusive),
    #   defaults to `'right'`.
    #
    # @return [Series]
    #
    # @note
    #   If you want to compute multiple aggregation statistics over the same dynamic
    #   window, consider using `rolling` - this method can cache the window size
    #   computation.
    #
    # @example
    #   start = DateTime.new(2001, 1, 1)
    #   stop = DateTime.new(2001, 1, 2)
    #   s = Polars::Series.new("index", 25.times.to_a)
    #   d = Polars::Series.new("date", Polars.datetime_range(start, stop, "1h", eager: true))
    #   s.rolling_quantile_by(d, "3h", quantile: 0.5)
    #   # =>
    #   # shape: (25,)
    #   # Series: 'index' [f64]
    #   # [
    #   #         0.0
    #   #         1.0
    #   #         1.0
    #   #         2.0
    #   #         3.0
    #   #         …
    #   #         19.0
    #   #         20.0
    #   #         21.0
    #   #         22.0
    #   #         23.0
    #   # ]
    def rolling_quantile_by(
      by,
      window_size,
      quantile:,
      interpolation: "nearest",
      min_samples: 1,
      closed: "right"
    )
      super
    end

    # Compute a rolling quantile.
    #
    # @param quantile [Float]
    #   Quantile between 0.0 and 1.0.
    # @param interpolation ["nearest", "higher", "lower", "midpoint", "linear"]
    #   Interpolation method.
    # @param window_size [Integer]
    #   The length of the window.
    # @param weights [Array]
    #   An optional slice with the same length as the window that will be multiplied
    #   elementwise with the values in the window.
    # @param min_samples [Integer]
    #   The number of values in the window that should be non-null before computing
    #   a result. If nil, it will be set equal to window size.
    # @param center [Boolean]
    #   Set the labels at the center of the window
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1.0, 2.0, 3.0, 4.0, 6.0, 8.0])
    #   s.rolling_quantile(0.33, window_size: 3)
    #   # =>
    #   # shape: (6,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         2.0
    #   #         3.0
    #   #         4.0
    #   #         6.0
    #   # ]
    #
    # @example
    #   s.rolling_quantile(0.33, interpolation: "linear", window_size: 3)
    #   # =>
    #   # shape: (6,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         1.66
    #   #         2.66
    #   #         3.66
    #   #         5.32
    #   # ]
    def rolling_quantile(
      quantile,
      interpolation: "nearest",
      window_size: 2,
      weights: nil,
      min_samples: nil,
      center: false
    )
      super
    end

    # Compute a rolling rank based on another column.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # Given a `by` column `<t_0, t_1, ..., t_n>`, then `closed="right"`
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
    # @return [Series]
    def rolling_rank_by(
      by,
      window_size,
      method: "average",
      seed: nil,
      min_samples: 1,
      closed: "right"
    )
      super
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
    # @return [Series]
    #
    # @example
    #   Polars::Series.new([1, 4, 4, 1, 9]).rolling_rank(3, method: "average")
    #   # =>
    #   # shape: (5,)
    #   # Series: '' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         2.5
    #   #         1.0
    #   #         3.0
    #   # ]
    def rolling_rank(
      window_size,
      method: "average",
      seed: nil,
      min_samples: nil,
      center: false
    )
      super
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
    # @return [Series]
    #
    # @example
    #   Polars::Series.new([1, 4, 2, 9]).rolling_skew(3)
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         0.381802
    #   #         0.47033
    #   # ]
    def rolling_skew(window_size, bias: true, min_samples: nil, center: false)
      super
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
    # @param center [Boolean]
    #   Set the labels at the center of the window.
    #
    # @return [Series]
    #
    # @example
    #   Polars::Series.new([1, 4, 2, 9]).rolling_kurtosis(3)
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         -1.5
    #   #         -1.5
    #   # ]
    def rolling_kurtosis(
      window_size,
      fisher: true,
      bias: true,
      min_samples: nil,
      center: false
    )
      super
    end

    # Sample from this Series.
    #
    # @param n [Integer]
    #   Number of items to return. Cannot be used with `fraction`. Defaults to 1 if
    #   `fraction` is nil.
    # @param fraction [Float]
    #   Fraction of items to return. Cannot be used with `n`.
    # @param with_replacement [Boolean]
    #   Allow values to be sampled more than once.
    # @param shuffle [Boolean]
    #   Shuffle the order of sampled data points.
    # @param seed [Integer]
    #   Seed for the random number generator. If set to nil (default), a random
    #   seed is used.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3, 4, 5])
    #   s.sample(n: 2, seed: 0)
    #   # =>
    #   # shape: (2,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         2
    #   #         5
    #   # ]
    def sample(
      n: nil,
      fraction: nil,
      with_replacement: false,
      shuffle: nil,
      seed: nil
    )
      super
    end

    # Get a boolean mask of the local maximum peaks.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3, 4, 5])
    #   s.peak_max
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         false
    #   #         false
    #   #         false
    #   #         false
    #   #         true
    #   # ]
    def peak_max
      super
    end

    # Get a boolean mask of the local minimum peaks.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [4, 1, 3, 2, 5])
    #   s.peak_min
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [bool]
    #   # [
    #   #         false
    #   #         true
    #   #         false
    #   #         true
    #   #         false
    #   # ]
    def peak_min
      super
    end

    # Count the number of unique values in this Series.
    #
    # @return [Integer]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 2, 3])
    #   s.n_unique
    #   # => 3
    def n_unique
      _s.n_unique
    end

    # Shrink Series memory usage.
    #
    # Shrinks the underlying array capacity to exactly fit the actual data.
    # (Note that this function does not change the Series data type).
    #
    # @return [Series]
    def shrink_to_fit(in_place: false)
      if in_place
        _s.shrink_to_fit
        self
      else
        series = clone
        series._s.shrink_to_fit
        series
      end
    end

    # Hash the Series.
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
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.hash_(42)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [u64]
    #   # [
    #   #         2374023516666777365
    #   #         10386026231460783898
    #   #         17796317186427479491
    #   # ]
    def hash_(seed = 0, seed_1 = nil, seed_2 = nil, seed_3 = nil)
      super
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
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [-(2**60), -2, 3])
    #   s.reinterpret(signed: false)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [u64]
    #   # [
    #   #         17293822569102704640
    #   #         18446744073709551614
    #   #         3
    #   # ]
    #
    # @example
    #   s.reinterpret(dtype: Polars::Int64)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         -1152921504606846976
    #   #         -2
    #   #         3
    #   # ]
    def reinterpret(signed: nil, dtype: nil)
      super
    end

    # Interpolate intermediate values. The interpolation method is linear.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, nil, nil, 5])
    #   s.interpolate
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.0
    #   #         2.0
    #   #         3.0
    #   #         4.0
    #   #         5.0
    #   # ]
    def interpolate(method: "linear")
      super
    end

    # Fill null values using interpolation based on another column.
    #
    # @param by [Expr]
    #   Column to interpolate values based on.
    #
    # @return [Series]
    #
    # @example Fill null values using linear interpolation.
    #   s = Polars::Series.new("a", [1, nil, nil, 3])
    #   by = Polars::Series.new("b", [1, 2, 7, 8])
    #   s.interpolate_by(by)
    #   # =>
    #   # shape: (4,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         1.0
    #   #         1.285714
    #   #         2.714286
    #   #         3.0
    #   # ]
    def interpolate_by(by)
      super
    end

    # Compute absolute values.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, -2, -3])
    #   s.abs
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    def abs
      super
    end

    # Assign ranks to data, dealing with ties appropriately.
    #
    # @param method ["average", "min", "max", "dense", "ordinal", "random"]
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
    #   - 'ordinal' : All values are given a distinct rank, corresponding to
    #     the order that the values occur in the Series.
    #   - 'random' : Like 'ordinal', but the rank for ties is not dependent
    #     on the order that the values occur in the Series.
    # @param descending [Boolean]
    #   Reverse the operation.
    # @param seed [Integer]
    #   If `method: "random"`, use this as seed.
    #
    # @return [Series]
    #
    # @example The 'average' method:
    #   s = Polars::Series.new("a", [3, 6, 1, 1, 6])
    #   s.rank
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         3.0
    #   #         4.5
    #   #         1.5
    #   #         1.5
    #   #         4.5
    #   # ]
    #
    # @example The 'ordinal' method:
    #   s = Polars::Series.new("a", [3, 6, 1, 1, 6])
    #   s.rank(method: "ordinal")
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [u32]
    #   # [
    #   #         3
    #   #         4
    #   #         1
    #   #         2
    #   #         5
    #   # ]
    def rank(method: "average", descending: false, seed: nil)
      super
    end

    # Calculate the n-th discrete difference.
    #
    # @param n [Integer]
    #   Number of slots to shift.
    # @param null_behavior ["ignore", "drop"]
    #   How to handle null values.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("s", [20, 10, 30, 25, 35], dtype: Polars::Int8)
    #   s.diff
    #   # =>
    #   # shape: (5,)
    #   # Series: 's' [i8]
    #   # [
    #   #         null
    #   #         -10
    #   #         20
    #   #         -5
    #   #         10
    #   # ]
    #
    # @example
    #   s.diff(n: 2)
    #   # =>
    #   # shape: (5,)
    #   # Series: 's' [i8]
    #   # [
    #   #         null
    #   #         null
    #   #         10
    #   #         15
    #   #         5
    #   # ]
    #
    # @example
    #   s.diff(n: 2, null_behavior: "drop")
    #   # =>
    #   # shape: (3,)
    #   # Series: 's' [i8]
    #   # [
    #   #         10
    #   #         15
    #   #         5
    #   # ]
    def diff(n: 1, null_behavior: "ignore")
      super
    end

    # Computes percentage change between values.
    #
    # Percentage change (as fraction) between current element and most-recent
    # non-null element at least `n` period(s) before the current element.
    #
    # Computes the change from the previous row by default.
    #
    # @param n [Integer]
    #   periods to shift for forming percent change.
    #
    # @return [Series]
    #
    # @example
    #   Polars::Series.new(0..9).pct_change
    #   # =>
    #   # shape: (10,)
    #   # Series: '' [f64]
    #   # [
    #   #         null
    #   #         inf
    #   #         1.0
    #   #         0.5
    #   #         0.333333
    #   #         0.25
    #   #         0.2
    #   #         0.166667
    #   #         0.142857
    #   #         0.125
    #   # ]
    #
    # @example
    #   Polars::Series.new([1, 2, 4, 8, 16, 32, 64, 128, 256, 512]).pct_change(n: 2)
    #   # =>
    #   # shape: (10,)
    #   # Series: '' [f64]
    #   # [
    #   #         null
    #   #         null
    #   #         3.0
    #   #         3.0
    #   #         3.0
    #   #         3.0
    #   #         3.0
    #   #         3.0
    #   #         3.0
    #   #         3.0
    #   # ]
    def pct_change(n: 1)
      super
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
    #   If `false`, the calculations are corrected for statistical bias.
    #
    # @return [Float, nil]
    #
    # @example
    #   s = Polars::Series.new([1, 2, 2, 4, 5])
    #   s.skew
    #   # => 0.34776706224699483
    def skew(bias: true)
      _s.skew(bias)
    end

    # Compute the kurtosis (Fisher or Pearson) of a dataset.
    #
    # Kurtosis is the fourth central moment divided by the square of the
    # variance. If Fisher's definition is used, then 3.0 is subtracted from
    # the result to give 0.0 for a normal distribution.
    # If bias is false, then the kurtosis is calculated using k statistics to
    # eliminate bias coming from biased moment estimators
    #
    # @param fisher [Boolean]
    #   If `true`, Fisher's definition is used (normal ==> 0.0). If `false`,
    #   Pearson's definition is used (normal ==> 3.0).
    # @param bias [Boolean]
    #   If `false`, the calculations are corrected for statistical bias.
    #
    # @return [Float, nil]
    #
    # @example
    #   s = Polars::Series.new("grades", [66, 79, 54, 97, 96, 70, 69, 85, 93, 75])
    #   s.kurtosis
    #   # => -1.0522623626787952
    #
    # @example
    #   s.kurtosis(fisher: false)
    #   # => 1.9477376373212048
    #
    # @example
    #   s.kurtosis(fisher: false, bias: false)
    #   # => 2.1040361802642717
    def kurtosis(fisher: true, bias: true)
      _s.kurtosis(fisher, bias)
    end

    # Set values outside the given boundaries to the boundary value.
    #
    # @param lower_bound [Numeric]
    #   Lower bound. Accepts expression input.
    #   Non-expression inputs are parsed as literals.
    #   If set to `nil` (default), no lower bound is applied.
    # @param upper_bound [Numeric]
    #   Upper bound. Accepts expression input.
    #   Non-expression inputs are parsed as literals.
    #   If set to `nil` (default), no upper bound is applied.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("foo", [-50, 5, nil, 50])
    #   s.clip(1, 10)
    #   # =>
    #   # shape: (4,)
    #   # Series: 'foo' [i64]
    #   # [
    #   #         1
    #   #         5
    #   #         null
    #   #         10
    #   # ]
    def clip(lower_bound = nil, upper_bound = nil)
      super
    end

    # Return the lower bound of this Series' dtype as a unit Series.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("s", [-1, 0, 1], dtype: Polars::Int32)
    #   s.lower_bound
    #   # =>
    #   # shape: (1,)
    #   # Series: 's' [i32]
    #   # [
    #   #         -2147483648
    #   # ]
    #
    # @example
    #   s = Polars::Series.new("s", [1.0, 2.5, 3.0], dtype: Polars::Float32)
    #   s.lower_bound
    #   # =>
    #   # shape: (1,)
    #   # Series: 's' [f32]
    #   # [
    #   #         -inf
    #   # ]
    def lower_bound
      super
    end

    # Return the upper bound of this Series' dtype as a unit Series.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("s", [-1, 0, 1], dtype: Polars::Int8)
    #   s.upper_bound
    #   # =>
    #   # shape: (1,)
    #   # Series: 's' [i8]
    #   # [
    #   #         127
    #   # ]
    #
    # @example
    #   s = Polars::Series.new("s", [1.0, 2.5, 3.0], dtype: Polars::Float64)
    #   s.upper_bound
    #   # =>
    #   # shape: (1,)
    #   # Series: 's' [f64]
    #   # [
    #   #         inf
    #   # ]
    def upper_bound
      super
    end

    # Replace values by different values.
    #
    # @param old [Object]
    #   Value or array of values to replace.
    #   Also accepts a mapping of values to their replacement.
    # @param new [Object]
    #   Value or array of values to replace by.
    #   Length must match the length of `old` or have length 1.
    #
    # @return [Series]
    #
    # @example Replace a single value by another value. Values that were not replaced remain unchanged.
    #   s = Polars::Series.new([1, 2, 2, 3])
    #   s.replace(2, 100)
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [i64]
    #   # [
    #   #         1
    #   #         100
    #   #         100
    #   #         3
    #   # ]
    #
    # @example Replace multiple values by passing arrays to the `old` and `new` parameters.
    #   s.replace([2, 3], [100, 200])
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [i64]
    #   # [
    #   #         1
    #   #         100
    #   #         100
    #   #         200
    #   # ]
    #
    # @example Passing a mapping with replacements is also supported as syntactic sugar.
    #   mapping = {2 => 100, 3 => 200}
    #   s.replace(mapping)
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [i64]
    #   # [
    #   #         1
    #   #         100
    #   #         100
    #   #         200
    #   # ]
    #
    # @example The original data type is preserved when replacing by values of a different data type.
    #   s = Polars::Series.new(["x", "y", "z"])
    #   mapping = {"x" => 1, "y" => 2, "z" => 3}
    #   s.replace(mapping)
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [str]
    #   # [
    #   #         "1"
    #   #         "2"
    #   #         "3"
    #   # ]
    def replace(old, new = NO_DEFAULT)
      super
    end

    # Replace all values by different values.
    #
    # @param old [Object]
    #   Value or array of values to replace.
    #   Also accepts a mapping of values to their replacement as syntactic sugar for
    #   `replace_strict(old: Polars::Series.new(mapping.keys), new: Polars::Series.new(mapping.values))`.
    # @param new [Object]
    #   Value or array of values to replace by.
    #   Length must match the length of `old` or have length 1.
    # @param default [Object]
    #   Set values that were not replaced to this value. If no default is specified,
    #   (default), an error is raised if any values were not replaced.
    #   Accepts expression input. Non-expression inputs are parsed as literals.
    # @param return_dtype [Object]
    #   The data type of the resulting Series. If set to `nil` (default),
    #   the data type is determined automatically based on the other inputs.
    #
    # @return [Series]
    #
    # @example Replace values by passing arrays to the `old` and `new` parameters.
    #   s = Polars::Series.new([1, 2, 2, 3])
    #   s.replace_strict([1, 2, 3], [100, 200, 300])
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [i64]
    #   # [
    #   #         100
    #   #         200
    #   #         200
    #   #         300
    #   # ]
    #
    # @example Passing a mapping with replacements is also supported as syntactic sugar.
    #   mapping = {1 => 100, 2 => 200, 3 => 300}
    #   s.replace_strict(mapping)
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [i64]
    #   # [
    #   #         100
    #   #         200
    #   #         200
    #   #         300
    #   # ]
    #
    # @example By default, an error is raised if any non-null values were not replaced. Specify a default to set all values that were not matched.
    #   mapping = {2 => 200, 3 => 300}
    #   s.replace_strict(mapping, default: -1)
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [i64]
    #   # [
    #   #         -1
    #   #         200
    #   #         200
    #   #         300
    #   # ]
    #
    # @example The default can be another Series.
    #   default = Polars::Series.new([2.5, 5.0, 7.5, 10.0])
    #   s.replace_strict(2, 200, default: default)
    #   # =>
    #   # shape: (4,)
    #   # Series: '' [f64]
    #   # [
    #   #         2.5
    #   #         200.0
    #   #         200.0
    #   #         10.0
    #   # ]
    #
    # @example Replacing by values of a different data type sets the return type based on a combination of the `new` data type and the `default` data type.
    #   s = Polars::Series.new(["x", "y", "z"])
    #   mapping = {"x" => 1, "y" => 2, "z" => 3}
    #   s.replace_strict(mapping)
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    #
    # @example
    #   s.replace_strict(mapping, default: "x")
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [str]
    #   # [
    #   #         "1"
    #   #         "2"
    #   #         "3"
    #   # ]
    #
    # @example Set the `return_dtype` parameter to control the resulting data type directly.
    #   s.replace_strict(mapping, return_dtype: Polars::UInt8)
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [u8]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ]
    def replace_strict(
      old,
      new = NO_DEFAULT,
      default: NO_DEFAULT,
      return_dtype: nil
    )
      super
    end

    # Convert from radians to degrees.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", (-4..5).map { |x| x * Math::PI })
    #   s.degrees
    #   # =>
    #   # shape: (9,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         -720.0
    #   #         -540.0
    #   #         -360.0
    #   #         -180.0
    #   #         0.0
    #   #         180.0
    #   #         360.0
    #   #         540.0
    #   #         720.0
    #   # ]
    def degrees
      super
    end

    # Convert from degrees to radians.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [-720, -540, -360, -180, 0, 180, 360, 540, 720])
    #   s.radians
    #   # =>
    #   # shape: (9,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         -12.566371
    #   #         -9.424778
    #   #         -6.283185
    #   #         -3.141593
    #   #         0.0
    #   #         3.141593
    #   #         6.283185
    #   #         9.424778
    #   #         12.566371
    #   # ]
    def radians
      super
    end

    # Reshape this Series to a flat Series or a Series of Lists.
    #
    # @param dimensions [Array]
    #   Tuple of the dimension sizes. If a -1 is used in any of the dimensions, that
    #   dimension is inferred.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("foo", [1, 2, 3, 4, 5, 6, 7, 8, 9])
    #   square = s.reshape([3, 3])
    #   # =>
    #   # shape: (3,)
    #   # Series: 'foo' [array[i64, 3]]
    #   # [
    #   #         [1, 2, 3]
    #   #         [4, 5, 6]
    #   #         [7, 8, 9]
    #   # ]
    #
    # @example
    #   square.reshape([9])
    #   # =>
    #   # shape: (9,)
    #   # Series: 'foo' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         4
    #   #         5
    #   #         6
    #   #         7
    #   #         8
    #   #         9
    #   # ]
    def reshape(dimensions)
      self.class._from_rbseries(_s.reshape(dimensions))
    end

    # Shuffle the contents of this Series.
    #
    # @param seed [Integer, nil]
    #   Seed for the random number generator.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.shuffle(seed: 1)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         2
    #   #         3
    #   #         1
    #   # ]
    def shuffle(seed: nil)
      super
    end

    # Exponentially-weighted moving average.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, 2, 3])
    #   s.ewm_mean(com: 1, ignore_nulls: false)
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         1.0
    #   #         1.666667
    #   #         2.428571
    #   # ]
    def ewm_mean(
      com: nil,
      span: nil,
      half_life: nil,
      alpha: nil,
      adjust: true,
      min_samples: 1,
      ignore_nulls: false
    )
      super
    end

    # Compute exponentially-weighted moving sum.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new([1, 2, 3])
    #   s.ewm_sum(alpha: 0.5)
    #   # =>
    #   # shape: (3,)
    #   # Series: '' [f64]
    #   # [
    #   #         1.0
    #   #         2.5
    #   #         4.25
    #   # ]
    def ewm_sum(
      com: nil,
      span: nil,
      half_life: nil,
      alpha: nil,
      min_samples: 1,
      ignore_nulls: false
    )
      super
    end

    # Compute time-based exponentially weighted moving average.
    #
    # @param by [Object]
    #   Times to calculate average by. Should be `DateTime`, `Date`, `UInt64`,
    #   `UInt32`, `Int64`, or `Int32` data type.
    # @param half_life [String]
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
    # @return [Series]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "values" => [0, 1, 2, nil, 4],
    #       "times" => [
    #         Date.new(2020, 1, 1),
    #         Date.new(2020, 1, 3),
    #         Date.new(2020, 1, 10),
    #         Date.new(2020, 1, 15),
    #         Date.new(2020, 1, 17)
    #       ]
    #     }
    #   ).sort("times")
    #   df["values"].ewm_mean_by(df["times"], half_life: "4d")
    #   # =>
    #   # shape: (5,)
    #   # Series: 'values' [f64]
    #   # [
    #   #         0.0
    #   #         0.292893
    #   #         1.492474
    #   #         null
    #   #         3.254508
    #   # ]
    def ewm_mean_by(
      by,
      half_life:
    )
      super
    end

    # Compute time-based exponentially weighted moving sum.
    #
    # @note
    #   This functionality is considered **unstable**. It may be changed
    #   at any point without it being considered a breaking change.
    #
    # @param by [Object]
    #   Times to calculate the sum by. Should be `DateTime`, `Date`, `UInt64`,
    #   `UInt32`, `Int64`, or `Int32` data type.
    # @param half_life [Object]
    #   Unit over which observation decays to half its value.
    #
    # @return [Series]
    #
    # @example
    #   df = Polars::DataFrame.new(
    #     {
    #       "values" => [1, 2, 3, 4, 5],
    #       "times" => [0, 1, 2, 5, 6]
    #     }
    #   )
    #   df["values"].ewm_sum_by(df["times"], half_life: "1i")
    #   # =>
    #   # shape: (5,)
    #   # Series: 'values' [f64]
    #   # [
    #   #         1.0
    #   #         2.5
    #   #         4.25
    #   #         4.53125
    #   #         7.265625
    #   # ]
    def ewm_sum_by(
      by,
      half_life:
    )
      super
    end

    # Exponentially-weighted moving standard deviation.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.ewm_std(com: 1, ignore_nulls: false)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         null
    #   #         0.707107
    #   #         0.963624
    #   # ]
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
      super
    end

    # Exponentially-weighted moving variance.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.ewm_var(com: 1, ignore_nulls: false)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [f64]
    #   # [
    #   #         null
    #   #         0.5
    #   #         0.928571
    #   # ]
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
      super
    end

    # Extend the Series with given number of values.
    #
    # @param value [Object]
    #   The value to extend the Series with. This value may be `nil` to fill with
    #   nulls.
    # @param n [Integer]
    #   The number of values to extend.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.extend_constant(99, 2)
    #   # =>
    #   # shape: (5,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         99
    #   #         99
    #   # ]
    def extend_constant(value, n)
      super
    end

    # Flags the Series as sorted.
    #
    # Enables downstream code to user fast paths for sorted arrays.
    #
    # @param descending [Boolean]
    #   If the Series order is reversed, e.g. descending.
    #
    # @return [Series]
    #
    # @note
    #   This can lead to incorrect results if this Series is not sorted!!
    #   Use with care!
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.set_sorted.max
    #   # => 3
    def set_sorted(descending: false)
      Utils.wrap_s(_s.set_sorted(descending))
    end

    # Create a new Series filled with values from the given index.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3, 4, 5])
    #   s.new_from_index(1, 3)
    #   # =>
    #   # shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         2
    #   #         2
    #   #         2
    #   # ]
    def new_from_index(index, length)
      Utils.wrap_s(_s.new_from_index(index, length))
    end

    # Shrink numeric columns to the minimal required datatype.
    #
    # Shrink to the dtype needed to fit the extrema of this Series.
    # This can be used to reduce memory pressure.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3, 4, 5, 6])
    #   s.shrink_dtype
    #   # =>
    #   # shape: (6,)
    #   # Series: 'a' [i8]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   #         4
    #   #         5
    #   #         6
    #   # ]
    def shrink_dtype
      Utils.wrap_s(_s.shrink_dtype)
    end

    # Get the chunks of this Series as a list of Series.
    #
    # @return [Array]
    #
    # @example
    #   s1 = Polars::Series.new("a", [1, 2, 3])
    #   s2 = Polars::Series.new("a", [4, 5, 6])
    #   s = Polars.concat([s1, s2], rechunk: false)
    #   s.get_chunks
    #   # =>
    #   # [shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         1
    #   #         2
    #   #         3
    #   # ], shape: (3,)
    #   # Series: 'a' [i64]
    #   # [
    #   #         4
    #   #         5
    #   #         6
    #   # ]]
    def get_chunks
      _s.get_chunks
    end

    # Aggregate values into a list.
    #
    # @return [Series]
    #
    # @example
    #   s = Polars::Series.new("a", [1, 2, 3])
    #   s.implode
    #   # =>
    #   # shape: (1,)
    #   # Series: 'a' [list[i64]]
    #   # [
    #   #         [1, 2, 3]
    #   # ]
    def implode
      super
    end

    # Evaluate the number of set bits.
    #
    # @return [Series]
    def bitwise_count_ones
      super
    end

    # Evaluate the number of unset bits.
    #
    # @return [Series]
    def bitwise_count_zeros
      super
    end

    # Evaluate the number most-significant set bits before seeing an unset bit.
    #
    # @return [Series]
    def bitwise_leading_ones
      super
    end

    # Evaluate the number most-significant unset bits before seeing a set bit.
    #
    # @return [Series]
    def bitwise_leading_zeros
      super
    end

    # Evaluate the number least-significant set bits before seeing an unset bit.
    #
    # @return [Series]
    def bitwise_trailing_ones
      super
    end

    # Evaluate the number least-significant unset bits before seeing a set bit.
    #
    # @return [Series]
    def bitwise_trailing_zeros
      super
    end

    # Perform an aggregation of bitwise ANDs.
    #
    # @return [Object]
    def bitwise_and
      _s.bitwise_and
    end

    # Perform an aggregation of bitwise ORs.
    #
    # @return [Object]
    def bitwise_or
      _s.bitwise_or
    end

    # Perform an aggregation of bitwise XORs.
    #
    # @return [Object]
    def bitwise_xor
      _s.bitwise_xor
    end

    # Get the first element of the Series.
    #
    # Returns `nil` if the Series is empty.
    #
    # @param ignore_nulls [Boolean]
    #   Ignore null values (default `false`).
    #   If set to `true`, the first non-null value is returned, otherwise `nil` is
    #   returned if no non-null value exists.
    #
    # @return [Object]
    def first(ignore_nulls: false)
      _s.first(ignore_nulls)
    end

    # Get the last element of the Series.
    #
    # Returns `nil` if the Series is empty.
    #
    # @param ignore_nulls [Boolean]
    #   Ignore null values (default `false`).
    #   If set to `true`, the last non-null value is returned, otherwise `nil` is
    #   returned if no non-null value exists.
    #
    # @return [Object]
    def last(ignore_nulls: false)
      _s.last(ignore_nulls)
    end

    # Approximate count of unique values.
    #
    # This is done using the HyperLogLog++ algorithm for cardinality estimation.
    #
    # @return [Object]
    def approx_n_unique
      _s.approx_n_unique
    end

    # Compute approximate quantile(s) of this Series.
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
    # @return [Object]
    #
    # @example Get the approximate median
    #   s = Polars::Series.new("a", 10_000.times)
    #   s.approx_quantile(0.5)
    #   # => 5000
    #
    # @example Allow for a large error (10% of the rank)
    #   s.approx_quantile(0.5, error: 0.1)
    #   # => 5006
    #
    # @example Get several quantiles at once
    #   s.approx_quantile([0.25, 0.75])
    #   # => [2500, 7499]
    #
    # @example Explicitly use an algorithm that is accurate at the high tail
    #   s.approx_quantile(0.999, method: "req_hi", error: 0.1)
    #   # => 9989
    def approx_quantile(
      quantile,
      method: "auto",
      error: 0.001,
      error_tightness: "empirical"
    )
      out =
        to_frame
        .select_seq(
          F.col(name).approx_quantile(
            quantile,
            method: method,
            error: error,
            error_tightness: error_tightness
          )
        )
        .to_series
      # A list of quantiles comes back as a single list element.
      quantile.is_a?(::Array) ? out.item.to_a : out.item
    end

    # Create an object namespace of all list related methods.
    #
    # @return [ListNameSpace]
    def list
      ListNameSpace.new(self)
    end

    # Create an object namespace of all array related methods.
    #
    # @return [ArrayNameSpace]
    def arr
      ArrayNameSpace.new(self)
    end

    # Create an object namespace of all binary related methods.
    #
    # @return [BinaryNameSpace]
    def bin
      BinaryNameSpace.new(self)
    end

    # Create an object namespace of all categorical related methods.
    #
    # @return [CatNameSpace]
    def cat
      CatNameSpace.new(self)
    end

    # Create an object namespace of all datetime related methods.
    #
    # @return [DateTimeNameSpace]
    def dt
      DateTimeNameSpace.new(self)
    end

    # Create an object namespace of all string related methods.
    #
    # @return [StringNameSpace]
    def str
      StringNameSpace.new(self)
    end

    # Create an object namespace of all struct related methods.
    #
    # @return [StructNameSpace]
    def struct
      StructNameSpace.new(self)
    end

    # Create an object namespace of all map related methods.
    #
    # @return [MapNameSpace]
    def map(**kwargs)
      raise "Use map_elements instead" if block_given? || kwargs.any?
      MapNameSpace.new(self)
    end

    # Create an object namespace of all extension type related methods.
    #
    # @return [ExtensionNameSpace]
    def ext
      ExtensionNameSpace.new(self)
    end

    # Create a plot namespace.
    #
    # @return [SeriesPlot]
    #
    # @example Histogram:
    #   s = Polars::Series.new([1, 4, 4, 6, 2, 4, 3, 5, 5, 7, 1])
    #   s.plot.hist
    def plot
      SeriesPlot.new(self)
    end

    # Repeat the elements in this Series as specified in the given expression.
    #
    # The repeated elements are expanded into a List.
    #
    # @param by [Object]
    #   Numeric column that determines how often the values will be repeated.
    #   The column will be coerced to UInt32. Give this dtype to make the coercion
    #   a no-op.
    #
    # @return [Object]
    def repeat_by(by)
      super
    end

    private

    def initialize_copy(other)
      super
      self._s = _s._clone
    end

    def coerce(other)
      if other.is_a?(Numeric)
        # TODO improve
        series = to_frame.select(Polars.lit(other)).to_series
        [series, self]
      else
        raise TypeError, "#{self.class} can't be coerced into #{other.class}"
      end
    end

    def _pos_idxs(idxs)
      idx_type = Plr.get_index_type

      if idxs.is_a?(Series)
        if idxs.dtype == idx_type
          return idxs
        end
        if [UInt8, UInt16, idx_type == UInt32 ? UInt64 : UInt32, Int8, Int16, Int32, Int64].include?(idxs.dtype)
          if idx_type == UInt32
            if [Int64, UInt64].include?(idxs.dtype)
              if idxs.max >= 2**32
                raise ArgumentError, "Index positions should be smaller than 2^32."
              end
            end
            if idxs.dtype == Int64
              if idxs.min < -(2**32)
                raise ArgumentError, "Index positions should be bigger than -2^32 + 1."
              end
            end
          end
          if [Int8, Int16, Int32, Int64].include?(idxs.dtype)
            if idxs.min < 0
              if idx_type == UInt32
                if [Int8, Int16].include?(idxs.dtype)
                  idxs = idxs.cast(Int32)
                end
              else
                if [Int8, Int16, Int32].include?(idxs.dtype)
                  idxs = idxs.cast(Int64)
                end
              end

              # Update negative indexes to absolute indexes.
              return (
                idxs.to_frame
                .select(
                  Polars.when(Polars.col(idxs.name) < 0)
                    .then(len + Polars.col(idxs.name))
                    .otherwise(Polars.col(idxs.name))
                    .cast(idx_type)
                )
                .to_series(0)
              )
            end
          end

          return idxs.cast(idx_type)
        end
      end

      raise ArgumentError, "Unsupported idxs datatype."
    end

    def _comp(other, op)
      if dtype == Boolean && Utils.bool?(other) && [:eq, :neq].include?(op)
        if (other == true && op == :eq) || (other == false && op == :neq)
          return clone
        elsif (other == false && op == :eq) || (other == true && op == :neq)
          return !self
        end
      end

      if other.is_a?(::Time) && dtype.is_a?(Datetime)
        ts = Utils.datetime_to_int(other, time_unit)
        f = ffi_func("#{op}_<>", Int64, _s)
        fail if f.nil?
        return Utils.wrap_s(f.(ts))
      elsif other.is_a?(::Date) && dtype == Date
        d = Utils.date_to_int(other)
        f = ffi_func("#{op}_<>", Int32, _s)
        fail if f.nil?
        return Utils.wrap_s(f.(d))
      end

      if other.is_a?(Series)
        return Utils.wrap_s(_s.send(op, other._s))
      end

      f = ffi_func("#{op}_<>", dtype, _s)
      if f.nil?
        raise NotImplementedError
      end
      Utils.wrap_s(f.(other))
    end

    def ffi_func(name, dtype, _s)
      _s.method(name.sub("<>", DTYPE_TO_FFINAME.fetch(dtype.class))) if DTYPE_TO_FFINAME.key?(dtype.class)
    end

    def _arithmetic(other, op)
      if other.is_a?(Expr)
        other = to_frame.select(other).to_series
      end
      if other.is_a?(Series)
        return Utils.wrap_s(_s.send(op, other._s))
      end

      if (other.is_a?(Float) || other.is_a?(::Date) || other.is_a?(::DateTime) || other.is_a?(::Time) || other.is_a?(::String)) && !dtype.float?
        _s2 = Utils.sequence_to_rbseries(name, [other])
        return Utils.wrap_s(_s.send(op, _s2))
      end

      f = ffi_func("#{op}_<>", dtype, _s)
      if f.nil?
        raise ArgumentError, "cannot do arithmetic with series of dtype: #{dtype} and argument of type: #{other.class.name}"
      end
      Utils.wrap_s(f.(other))
    end

    DTYPE_TO_FFINAME = {
      Int8 => "i8",
      Int16 => "i16",
      Int32 => "i32",
      Int64 => "i64",
      Int128 => "i128",
      UInt8 => "u8",
      UInt16 => "u16",
      UInt32 => "u32",
      UInt64 => "u64",
      UInt128 => "u128",
      Float16 => "f16",
      Float32 => "f32",
      Float64 => "f64",
      Boolean => "bool",
      String => "str",
      List => "list",
      Date => "date",
      Datetime => "datetime",
      Duration => "duration",
      Time => "time",
      Object => "object",
      Categorical => "categorical",
      Struct => "struct",
      Binary => "binary"
    }
  end
end
