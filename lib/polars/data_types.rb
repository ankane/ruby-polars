module Polars
  # Base class for all Polars data types.
  class DataType
    # Return this DataType's fundamental/root type class.
    #
    # @return [Class]
    #
    # @example
    #   Polars::Datetime.new("ns").base_type
    #   # => Polars::Datetime
    # @example
    #   Polars::List.new(Polars::Int32).base_type
    #   # => Polars::List
    # @example
    #   Polars::Struct.new([Polars::Field.new("a", Polars::Int64), Polars::Field.new("b", Polars::Boolean)]).base_type
    #   # => Polars::Struct
    def self.base_type
      self
    end

    # Return this DataType's fundamental/root type class.
    #
    # @return [Class]
    def base_type
      is_a?(DataType) ? self.class : self
    end

    # Check if this DataType is the same as another DataType.
    #
    # @return [Boolean]
    def self.==(other)
      eql?(other) || other.is_a?(self)
    end

    # Check if this DataType is the same as another DataType.
    #
    # @return [Boolean]
    def ==(other)
      if other.is_a?(Class)
        is_a?(other)
      else
        other.instance_of?(self.class)
      end
    end

    # Check whether the data type is a numeric type.
    #
    # @return [Boolean]
    def self.numeric?
      self < NumericType
    end

    # Check whether the data type is a decimal type.
    #
    # @return [Boolean]
    def self.decimal?
      self == Decimal
    end

    # Check whether the data type is an integer type.
    #
    # @return [Boolean]
    def self.integer?
      self < IntegerType
    end

    # Check whether the data type is a signed integer type.
    #
    # @return [Boolean]
    def self.signed_integer?
      self < SignedIntegerType
    end

    # Check whether the data type is an unsigned integer type.
    #
    # @return [Boolean]
    def self.unsigned_integer?
      self < UnsignedIntegerType
    end

    # Check whether the data type is a float type.
    #
    # @return [Boolean]
    def self.float?
      self < FloatType
    end

    # Check whether the data type is a temporal type.
    #
    # @return [Boolean]
    def self.temporal?
      self < TemporalType
    end

    # Check whether the data type is a nested type.
    #
    # @return [Boolean]
    def self.nested?
      self < NestedType
    end

    # Return a `DataTypeExpr` with a static `DataType`.
    #
    # @return [Expr]
    #
    # @example
    #   Polars::Int16.new.to_dtype_expr.collect_dtype({})
    #   # => Polars::Int16
    def self.to_dtype_expr
      DataTypeExpr._from_rbdatatype_expr(RbDataTypeExpr.from_dtype(self))
    end

    [:numeric?, :decimal?, :integer?, :signed_integer?, :unsigned_integer?, :float?, :temporal?, :nested?].each do |v|
      define_method(v) do
        self.class.public_send(v)
      end
    end

    # Return a `DataTypeExpr` with a static `DataType`.
    #
    # @return [Expr]
    #
    # @example
    #   Polars::Int16.new.to_dtype_expr.collect_dtype({})
    #   # => Polars::Int16
    def to_dtype_expr
      DataTypeExpr._from_rbdatatype_expr(RbDataTypeExpr.from_dtype(self))
    end

    # Returns a string representing the data type.
    #
    # @return [String]
    def to_s
      self.class.name
    end

    # Returns a string representing the data type.
    #
    # @return [String]
    def inspect
      to_s
    end
  end

  # Base class for numeric data types.
  class NumericType < DataType
  end

  # Base class for integral data types.
  class IntegerType < NumericType
  end

  # @private
  IntegralType = IntegerType

  # Base class for signed integer data types.
  class SignedIntegerType < IntegerType
  end

  # Base class for unsigned integer data types.
  class UnsignedIntegerType < IntegerType
  end

  # Base class for float data types.
  class FloatType < NumericType
  end

  # Base class for temporal data types.
  class TemporalType < DataType
  end

  # Base class for nested data types.
  class NestedType < DataType
  end

  # 8-bit signed integer type.
  class Int8 < SignedIntegerType
  end

  # 16-bit signed integer type.
  class Int16 < SignedIntegerType
  end

  # 32-bit signed integer type.
  class Int32 < SignedIntegerType
  end

  # 64-bit signed integer type.
  class Int64 < SignedIntegerType
  end

  # 128-bit signed integer type.
  class Int128 < SignedIntegerType
  end

  # 8-bit unsigned integer type.
  class UInt8 < UnsignedIntegerType
  end

  # 16-bit unsigned integer type.
  class UInt16 < UnsignedIntegerType
  end

  # 32-bit unsigned integer type.
  class UInt32 < UnsignedIntegerType
  end

  # 64-bit unsigned integer type.
  class UInt64 < UnsignedIntegerType
  end

  # 128-bit unsigned integer type.
  class UInt128 < UnsignedIntegerType
  end

  # 16-bit floating point type.
  class Float16 < FloatType
  end

  # 32-bit floating point type.
  class Float32 < FloatType
  end

  # 64-bit floating point type.
  class Float64 < FloatType
  end

  # Decimal 128-bit type with an optional precision and non-negative scale.
  #
  # NOTE: this is an experimental work-in-progress feature and may not work as expected.
  class Decimal < NumericType
    attr_reader :precision, :scale

    def initialize(precision = nil, scale = 0)
      if precision.nil?
        precision = 38
      end

      @precision = precision
      @scale = scale
    end

    def ==(other)
      if other.eql?(Decimal)
        true
      elsif other.is_a?(Decimal)
        precision == other.precision && scale == other.scale
      else
        false
      end
    end

    def to_s
      "#{self.class.name}(precision: #{precision.inspect}, scale: #{scale.inspect})"
    end
  end

  # Boolean type.
  class Boolean < DataType
  end

  # UTF-8 encoded string type.
  class String < DataType
  end

  # @private
  # Allow Utf8 as an alias for String
  Utf8 = String

  # Binary type.
  class Binary < DataType
  end

  # Calendar date type.
  class Date < TemporalType
  end

  # Time of day type.
  class Time < TemporalType
  end

  # Calendar date and time type.
  class Datetime < TemporalType
    attr_reader :time_unit, :time_zone

    def initialize(time_unit = "us", time_zone = nil)
      @time_unit = time_unit || "us"
      @time_zone = time_zone
    end

    def ==(other)
      if other.eql?(Datetime)
        true
      elsif other.is_a?(Datetime)
        time_unit == other.time_unit && time_zone == other.time_zone
      else
        false
      end
    end

    def to_s
      "#{self.class.name}(time_unit: #{time_unit.inspect}, time_zone: #{time_zone.inspect})"
    end
  end

  # Time duration/delta type.
  class Duration < TemporalType
    attr_reader :time_unit

    def initialize(time_unit = "us")
      @time_unit = time_unit
    end

    def ==(other)
      if other.eql?(Duration)
        true
      elsif other.is_a?(Duration)
        time_unit == other.time_unit
      else
        false
      end
    end

    def to_s
      "#{self.class.name}(time_unit: #{time_unit.inspect})"
    end
  end

  # A named collection of categories for `Categorical`.
  #
  # Two categories are considered equal (and will use the same physical mapping of
  # categories to strings) if they have the same name, namespace and physical backing
  # type, even if they are created in separate calls to `Categories`.
  #
  # @note
  #   This functionality is currently considered **unstable**. It may be
  #   changed at any point without it being considered a breaking change.
  class Categories
    attr_accessor :_categories

    def initialize(name = nil)
      if name.nil? || name == ""
        self._categories = RbCategories.global_categories
        return
      end

      raise Todo
    end

    # @private
    def self._from_rb_categories(rb_categories)
      slf = new
      slf._categories = rb_categories
      slf
    end
  end

  # A categorical encoding of a set of strings.
  class Categorical < DataType
    attr_reader :ordering, :categories

    def initialize(ordering = "physical", **kwargs)
      if ordering.is_a?(Categories)
        @ordering = "lexical"
        @categories = ordering
        # assert kwargs.length == 0
        return
      end

      @ordering = "lexical"
      if kwargs[:categories]
        # assert kwargs.length == 1
        @categories = kwargs[:categories]
      else
        # assert kwargs.length == 0
        @categories = Categories.new
      end
    end
  end

  # A fixed set categorical encoding of a set of strings.
  #
  # NOTE: this is an experimental work-in-progress feature and may not work as expected.
  class Enum < DataType
    attr_reader :categories

    def initialize(categories)
      if !categories.is_a?(Series)
        categories = Series.new(categories)
      end

      if categories.empty?
        @categories = Series.new("category", [], dtype: String)
        return
      end

      if categories.null_count > 0
        msg = "Enum categories must not contain null values"
        raise TypeError, msg
      end

      if (dtype = categories.dtype) != String
        msg = "Enum categories must be strings; found data of type #{dtype}"
        raise TypeError, msg
      end

      if categories.n_unique != categories.len
        duplicate = categories.filter(categories.is_duplicated)[0]
        msg = "Enum categories must be unique; found duplicate #{duplicate}"
        raise ArgumentError, msg
      end

      @categories = categories.rechunk.alias("category")
    end

    def ==(other)
      if other.eql?(Enum)
        true
      elsif other.is_a?(Enum)
        categories == other.categories
      else
        false
      end
    end

    def to_s
      "#{self.class.name}(categories: #{categories.to_a.inspect})"
    end
  end

  # Type for wrapping arbitrary Ruby objects.
  class Object < DataType
  end

  # Type representing Null / nil values.
  class Null < DataType
  end

  # Type representing Datatype values that could not be determined statically.
  class Unknown < DataType
  end

  # Nested list/array type.
  class List < NestedType
    attr_reader :inner

    def initialize(inner)
      @inner = Utils.parse_into_dtype(inner)
    end

    def ==(other)
      if other.eql?(List)
        true
      elsif other.is_a?(List)
        @inner.nil? || other.inner.nil? || @inner == other.inner
      else
        false
      end
    end

    def to_s
      "#{self.class.name}(#{inner})"
    end
  end

  # Nested list/array type.
  class Array < NestedType
    attr_reader :inner, :size, :shape

    def initialize(inner, shape)
      if shape.nil?
        msg = "Array constructor is missing the required argument `shape`"
        raise TypeError, msg
      end

      inner_parsed = Utils.parse_into_dtype(inner)
      inner_shape = inner_parsed.is_a?(Array) ? inner_parsed.shape : []

      if shape.is_a?(Integer)
        @inner = inner_parsed
        @size = shape
        @shape = [shape] + inner_shape

      elsif shape.is_a?(::Array) && shape[0].is_a?(Integer)
        if shape.length > 1
          inner_parsed = Array.new(inner_parsed, shape[1..])
        end

        @inner = inner_parsed
        @size = shape[0]
        @shape = shape + inner_shape

      else
        msg = "invalid input for shape: #{shape.inspect}"
        raise TypeError, msg
      end
    end

    def ==(other)
      if other.eql?(Array)
        true
      elsif other.is_a?(Array)
        if @shape != other.shape
          false
        elsif @inner.nil? || other.inner.nil?
          true
        else
          @inner == other.inner
        end
      else
        false
      end
    end

    def to_s
      "#{self.class.name}(#{inner}, shape: #{shape.inspect})"
    end
  end

  # Definition of a single field within a `Struct` DataType.
  class Field
    attr_reader :name, :dtype

    def initialize(name, dtype)
      @name = name
      @dtype = Utils.parse_into_dtype(dtype)
    end

    def ==(other)
      name == other.name && dtype == other.dtype
    end

    def to_s
      "#{self.class.name}(#{name.inspect}, #{dtype})"
    end
  end

  # Struct composite type.
  class Struct < NestedType
    attr_reader :fields

    def initialize(fields)
      if fields.is_a?(Hash)
        @fields = fields.map { |n, d| Field.new(n, d) }
      else
        @fields = fields
      end
    end

    def ==(other)
      if other.eql?(Struct)
        true
      elsif other.is_a?(Struct)
        fields == other.fields
      else
        false
      end
    end

    def to_s
      "#{self.class.name}(#{fields.to_h { |f| [f.name, f.dtype] }})"
    end

    def to_schema
      @fields.to_h { |f| [f.name, f.dtype] }
    end
  end

  # Base class for extension data types.
  class BaseExtension < DataType
    def initialize(name, storage, metadata)
      @name = name
      @storage = storage
      @metadata = metadata
    end

    def self.ext_from_params(name, storage, metadata)
      slf = allocate
      slf.instance_variable_set(:@name, name)
      slf.instance_variable_set(:@storage, storage)
      slf.instance_variable_set(:@metadata, metadata)
      slf
    end

    def ext_name
      @name
    end

    def ext_storage
      @storage
    end

    def ext_metadata
      @metadata
    end

    def _string_repr
      s = ext_name.downcase
      if s.length <= 12
        s
      else
        s[...10] + ".."
      end
    end
  end

  # Generic extension data type.
  class Extension < BaseExtension
  end
end
