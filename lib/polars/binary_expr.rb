module Polars
  # Namespace for binary related expressions.
  class BinaryExpr
    # @private
    attr_accessor :_rbexpr

    # @private
    def initialize(expr)
      self._rbexpr = expr._rbexpr
    end

    # Check if binaries in Series contain a binary substring.
    #
    # @param literal [String]
    #   The binary substring to look for
    #
    # @return [Expr]
    #
    # @example
    #   colors = Polars::DataFrame.new(
    #     {
    #       "name" => ["black", "yellow", "blue"],
    #       "code" => ["\x00\x00\x00".b, "\xff\xff\x00".b, "\x00\x00\xff".b],
    #       "lit" => ["\x00".b, "\xff\x00".b, "\xff\xff".b]
    #     }
    #   )
    #   colors.select(
    #     "name",
    #     Polars.col("code").bin.contains("\xff".b).alias("contains_with_lit"),
    #     Polars.col("code").bin.contains(Polars.col("lit")).alias("contains_with_expr"),
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌────────┬───────────────────┬────────────────────┐
    #   # │ name   ┆ contains_with_lit ┆ contains_with_expr │
    #   # │ ---    ┆ ---               ┆ ---                │
    #   # │ str    ┆ bool              ┆ bool               │
    #   # ╞════════╪═══════════════════╪════════════════════╡
    #   # │ black  ┆ false             ┆ true               │
    #   # │ yellow ┆ true              ┆ true               │
    #   # │ blue   ┆ true              ┆ false              │
    #   # └────────┴───────────────────┴────────────────────┘
    def contains(literal)
      literal = Utils.parse_into_expression(literal, str_as_lit: true)
      Utils.wrap_expr(_rbexpr.binary_contains(literal))
    end

    # Return the byte offset of the first occurrence of a binary substring.
    #
    # If the substring is not found, returns nil.
    #
    # @note
    #   This functionality is considered **experimental**. It may be removed or
    #   changed at any point without it being considered a breaking change.
    #
    # @param literal [Object]
    #   The binary substring to look for.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"txt" => ["hello", "héllo", "world", nil]})
    #   df.with_columns(
    #     str_find: Polars.col("txt").str.find("l", literal: true),
    #     bin_find: Polars.col("txt").cast(Polars::Binary).bin.find("l".b)
    #   )
    #   # =>
    #   # shape: (4, 3)
    #   # ┌───────┬──────────┬──────────┐
    #   # │ txt   ┆ str_find ┆ bin_find │
    #   # │ ---   ┆ ---      ┆ ---      │
    #   # │ str   ┆ u32      ┆ u32      │
    #   # ╞═══════╪══════════╪══════════╡
    #   # │ hello ┆ 2        ┆ 2        │
    #   # │ héllo ┆ 2        ┆ 3        │
    #   # │ world ┆ 3        ┆ 3        │
    #   # │ null  ┆ null     ┆ null     │
    #   # └───────┴──────────┴──────────┘
    def find(literal)
      literal_pyexpr = Utils.parse_into_expression(literal, str_as_lit: true)
      Utils.wrap_expr(_rbexpr.bin_find(literal_pyexpr))
    end

    # Use the Aho-Corasick algorithm to find many matches.
    #
    # Returns the byte offset of the start of each match.
    #
    # @note
    #   This functionality is considered **experimental**. It may be removed or
    #   changed at any point without it being considered a breaking change.
    #
    # @param patterns [Object]
    #   Binary patterns to search.
    # @param ascii_case_insensitive [Boolean]
    #   Enable ASCII-aware case-insensitive matching.
    #   When this option is enabled, searching will be performed without respect
    #   to case for ASCII letters (a-z and A-Z) only.
    # @param overlapping [Boolean]
    #   Whether matches may overlap.
    # @param leftmost [Boolean]
    #   Guarantees in case there are overlapping matches that the leftmost match
    #   is used. In case there are multiple candidates for the leftmost match
    #   the pattern which comes first in patterns is used. May not be used
    #   together with overlapping = true.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"values" => ["discontent".b, "rhapsody".b]})
    #   patterns = ["winter".b, "disco".b, "onte".b, "discontent".b]
    #   df.with_columns(
    #     matches: Polars.col("values").bin.find_many(patterns),
    #     matches_overlapping: Polars.col("values").bin.find_many(
    #       patterns, overlapping: true
    #     )
    #   )
    #   # =>
    #   # shape: (2, 3)
    #   # ┌───────────────┬───────────┬─────────────────────┐
    #   # │ values        ┆ matches   ┆ matches_overlapping │
    #   # │ ---           ┆ ---       ┆ ---                 │
    #   # │ binary        ┆ list[u32] ┆ list[u32]           │
    #   # ╞═══════════════╪═══════════╪═════════════════════╡
    #   # │ b"discontent" ┆ [0]       ┆ [0, 4, 0]           │
    #   # │ b"rhapsody"   ┆ []        ┆ []                  │
    #   # └───────────────┴───────────┴─────────────────────┘
    def find_many(
      patterns,
      ascii_case_insensitive: false,
      overlapping: false,
      leftmost: false
    )
      if overlapping && leftmost
        msg = "can not match overlapping patterns when leftmost == true"
        raise ArgumentError, msg
      end
      patterns_rbexpr = Utils.parse_into_expression(patterns, str_as_lit: false)
      Utils.wrap_expr(
        _rbexpr.bin_find_many(
          patterns_rbexpr, ascii_case_insensitive, overlapping, leftmost
        )
      )
    end

    # Check if string values end with a binary substring.
    #
    # @param suffix [String]
    #   Suffix substring.
    #
    # @return [Expr]
    #
    # @example
    #   colors = Polars::DataFrame.new(
    #     {
    #       "name" => ["black", "yellow", "blue"],
    #       "code" => ["\x00\x00\x00".b, "\xff\xff\x00".b, "\x00\x00\xff".b],
    #       "suffix" => ["\x00".b, "\xff\x00".b, "\x00\x00".b]
    #     }
    #   )
    #   colors.select(
    #     "name",
    #     Polars.col("code").bin.ends_with("\xff".b).alias("ends_with_lit"),
    #     Polars.col("code").bin.ends_with(Polars.col("suffix")).alias("ends_with_expr")
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌────────┬───────────────┬────────────────┐
    #   # │ name   ┆ ends_with_lit ┆ ends_with_expr │
    #   # │ ---    ┆ ---           ┆ ---            │
    #   # │ str    ┆ bool          ┆ bool           │
    #   # ╞════════╪═══════════════╪════════════════╡
    #   # │ black  ┆ false         ┆ true           │
    #   # │ yellow ┆ false         ┆ true           │
    #   # │ blue   ┆ true          ┆ false          │
    #   # └────────┴───────────────┴────────────────┘
    def ends_with(suffix)
      suffix = Utils.parse_into_expression(suffix, str_as_lit: true)
      Utils.wrap_expr(_rbexpr.binary_ends_with(suffix))
    end

    # Check if values start with a binary substring.
    #
    # @param prefix [String]
    #   Prefix substring.
    #
    # @return [Expr]
    #
    # @example
    #   colors = Polars::DataFrame.new(
    #     {
    #       "name": ["black", "yellow", "blue"],
    #       "code": ["\x00\x00\x00".b, "\xff\xff\x00".b, "\x00\x00\xff".b],
    #       "prefix": ["\x00".b, "\xff\x00".b, "\x00\x00".b]
    #     }
    #   )
    #   colors.select(
    #     "name",
    #     Polars.col("code").bin.starts_with("\xff".b).alias("starts_with_lit"),
    #     Polars.col("code")
    #     .bin.starts_with(Polars.col("prefix"))
    #     .alias("starts_with_expr")
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌────────┬─────────────────┬──────────────────┐
    #   # │ name   ┆ starts_with_lit ┆ starts_with_expr │
    #   # │ ---    ┆ ---             ┆ ---              │
    #   # │ str    ┆ bool            ┆ bool             │
    #   # ╞════════╪═════════════════╪══════════════════╡
    #   # │ black  ┆ false           ┆ true             │
    #   # │ yellow ┆ true            ┆ false            │
    #   # │ blue   ┆ false           ┆ true             │
    #   # └────────┴─────────────────┴──────────────────┘
    def starts_with(prefix)
      prefix = Utils.parse_into_expression(prefix, str_as_lit: true)
      Utils.wrap_expr(_rbexpr.binary_starts_with(prefix))
    end

    # Decode a value using the provided encoding.
    #
    # @param encoding ["hex", "base64"]
    #   The encoding to use.
    # @param strict [Boolean]
    #   Raise an error if the underlying value cannot be decoded,
    #   otherwise mask out with a null value.
    #
    # @return [Expr]
    #
    # @example
    #   colors = Polars::DataFrame.new(
    #     {
    #       "name" => ["black", "yellow", "blue"],
    #       "encoded" => ["000000".b, "ffff00".b, "0000ff".b]
    #     }
    #   )
    #   colors.with_columns(
    #     Polars.col("encoded").bin.decode("hex").alias("code")
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌────────┬───────────┬─────────────────┐
    #   # │ name   ┆ encoded   ┆ code            │
    #   # │ ---    ┆ ---       ┆ ---             │
    #   # │ str    ┆ binary    ┆ binary          │
    #   # ╞════════╪═══════════╪═════════════════╡
    #   # │ black  ┆ b"000000" ┆ b"\x00\x00\x00" │
    #   # │ yellow ┆ b"ffff00" ┆ b"\xff\xff\x00" │
    #   # │ blue   ┆ b"0000ff" ┆ b"\x00\x00\xff" │
    #   # └────────┴───────────┴─────────────────┘
    def decode(encoding, strict: true)
      if encoding == "hex"
        Utils.wrap_expr(_rbexpr.binary_hex_decode(strict))
      elsif encoding == "base64"
        Utils.wrap_expr(_rbexpr.binary_base64_decode(strict))
      else
        raise ArgumentError, "encoding must be one of {{'hex', 'base64'}}, got #{encoding}"
      end
    end

    # Encode a value using the provided encoding.
    #
    # @param encoding ["hex", "base64"]
    #   The encoding to use.
    #
    # @return [Expr]
    #
    # @example
    #   colors = Polars::DataFrame.new(
    #     {
    #       "color" => ["black", "yellow", "blue"],
    #       "code" => ["\x00\x00\x00".b, "\xff\xff\x00".b, "\x00\x00\xff".b]
    #     }
    #   )
    #   colors.with_columns(
    #     Polars.col("code").bin.encode("hex").alias("encoded")
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌────────┬─────────────────┬─────────┐
    #   # │ color  ┆ code            ┆ encoded │
    #   # │ ---    ┆ ---             ┆ ---     │
    #   # │ str    ┆ binary          ┆ str     │
    #   # ╞════════╪═════════════════╪═════════╡
    #   # │ black  ┆ b"\x00\x00\x00" ┆ 000000  │
    #   # │ yellow ┆ b"\xff\xff\x00" ┆ ffff00  │
    #   # │ blue   ┆ b"\x00\x00\xff" ┆ 0000ff  │
    #   # └────────┴─────────────────┴─────────┘
    def encode(encoding)
      if encoding == "hex"
        Utils.wrap_expr(_rbexpr.binary_hex_encode)
      elsif encoding == "base64"
        Utils.wrap_expr(_rbexpr.binary_base64_encode)
      else
        raise ArgumentError, "encoding must be one of {{'hex', 'base64'}}, got #{encoding}"
      end
    end

    # Get the size of binary values in the given unit.
    #
    # @param unit ['b', 'kb', 'mb', 'gb', 'tb']
    #   Scale the returned size to the given unit.
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"data" => [512, 256, 1024].map { |n| "\x00".b * n }})
    #   df.with_columns(
    #     n_bytes: Polars.col("data").bin.size,
    #     n_kilobytes: Polars.col("data").bin.size("kb")
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌─────────────────────────────────┬─────────┬─────────────┐
    #   # │ data                            ┆ n_bytes ┆ n_kilobytes │
    #   # │ ---                             ┆ ---     ┆ ---         │
    #   # │ binary                          ┆ u32     ┆ f64         │
    #   # ╞═════════════════════════════════╪═════════╪═════════════╡
    #   # │ b"\x00\x00\x00\x00\x00\x00\x00… ┆ 512     ┆ 0.5         │
    #   # │ b"\x00\x00\x00\x00\x00\x00\x00… ┆ 256     ┆ 0.25        │
    #   # │ b"\x00\x00\x00\x00\x00\x00\x00… ┆ 1024    ┆ 1.0         │
    #   # └─────────────────────────────────┴─────────┴─────────────┘
    def size(unit = "b")
      sz = Utils.wrap_expr(_rbexpr.bin_size_bytes)
      sz = Utils.scale_bytes(sz, to: unit)
      sz
    end

    # Interpret a buffer as a numerical Polars type.
    #
    # @param dtype [Object]
    #   Which type to interpret binary column into.
    # @param endianness : ["big", "little"]
    #   Which endianness to use when interpreting bytes, by default "little".
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"data" => ["\x05\x00\x00\x00".b, "\x10\x00\x01\x00".b]})
    #   df.with_columns(
    #     bin2int: Polars.col("data").bin.reinterpret(
    #      dtype: Polars::Int32, endianness: "little"
    #     )
    #   )
    #   # =>
    #   # shape: (2, 2)
    #   # ┌─────────────────────┬─────────┐
    #   # │ data                ┆ bin2int │
    #   # │ ---                 ┆ ---     │
    #   # │ binary              ┆ i32     │
    #   # ╞═════════════════════╪═════════╡
    #   # │ b"\x05\x00\x00\x00" ┆ 5       │
    #   # │ b"\x10\x00\x01\x00" ┆ 65552   │
    #   # └─────────────────────┴─────────┘
    def reinterpret(
      dtype:,
      endianness: "little"
    )
      dtype = Utils.parse_into_datatype_expr(dtype)

      Utils.wrap_expr(
        _rbexpr.bin_reinterpret(dtype._rbdatatype_expr, endianness)
      )
    end

    # Slice the binary values.
    #
    # @param offset [Object]
    #     Start index. Negative indexing is supported.
    # @param length [Object]
    #   Length of the slice. If set to `nil` (default), the slice is taken to the
    #   end of the value.
    #
    # @return [Expr]
    #
    # @example
    #   colors = Polars::DataFrame.new(
    #     {
    #       "name" => ["black", "yellow", "blue"],
    #       "code" => ["\x00\x00\x00".b, "\xff\xff\x00".b, "\x00\x00\xff".b]
    #     }
    #   )
    #   colors.with_columns(
    #     Polars.col("code").bin.slice(1, 2).alias("sliced")
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌────────┬─────────────────┬─────────────┐
    #   # │ name   ┆ code            ┆ sliced      │
    #   # │ ---    ┆ ---             ┆ ---         │
    #   # │ str    ┆ binary          ┆ binary      │
    #   # ╞════════╪═════════════════╪═════════════╡
    #   # │ black  ┆ b"\x00\x00\x00" ┆ b"\x00\x00" │
    #   # │ yellow ┆ b"\xff\xff\x00" ┆ b"\xff\x00" │
    #   # │ blue   ┆ b"\x00\x00\xff" ┆ b"\x00\xff" │
    #   # └────────┴─────────────────┴─────────────┘
    def slice(offset, length = nil)
      offset_rbexpr = Utils.parse_into_expression(offset)
      length_rbexpr = Utils.parse_into_expression(length)
      Utils.wrap_expr(_rbexpr.bin_slice(offset_rbexpr, length_rbexpr))
    end

    # Take the first `n` bytes of the binary values.
    #
    # @param n [Object]
    #   Length of the slice (integer or expression). Negative indexing is supported;
    #   see note (2) below.
    #
    # @return [Expr]
    #
    # @note
    #   (1) A similar method exists for taking the last `n` bytes: :func:`tail`.
    #   (2) If `n` is negative, it is interpreted as "until the nth byte from the end",
    #       e.g., ``head(-3)`` returns all but the last three bytes.
    #
    # @example
    #   colors = Polars::DataFrame.new(
    #     {
    #       "name" => ["black", "yellow", "blue"],
    #       "code" => ["\x00\x00\x00".b, "\xff\xff\x00".b, "\x00\x00\xff".b]
    #     }
    #   )
    #   colors.with_columns(
    #     Polars.col("code").bin.head(2).alias("head")
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌────────┬─────────────────┬─────────────┐
    #   # │ name   ┆ code            ┆ head        │
    #   # │ ---    ┆ ---             ┆ ---         │
    #   # │ str    ┆ binary          ┆ binary      │
    #   # ╞════════╪═════════════════╪═════════════╡
    #   # │ black  ┆ b"\x00\x00\x00" ┆ b"\x00\x00" │
    #   # │ yellow ┆ b"\xff\xff\x00" ┆ b"\xff\xff" │
    #   # │ blue   ┆ b"\x00\x00\xff" ┆ b"\x00\x00" │
    #   # └────────┴─────────────────┴─────────────┘
    def head(n = 5)
      n_rbexpr = Utils.parse_into_expression(n, str_as_lit: false)
      Utils.wrap_expr(_rbexpr.bin_head(n_rbexpr))
    end

    # Take the last `n` bytes of the binary values.
    #
    # @param n [Object]
    #   Length of the slice (integer or expression). Negative indexing is supported;
    #   see note (2) below.
    #
    # @return [Expr]
    #
    # @note
    #   (1) A similar method exists for taking the first `n` bytes: `head`.
    #   (2) If `n` is negative, it is interpreted as "starting at the nth byte",
    #       e.g., ``tail(-3)`` returns all but the first three bytes.
    #
    # @example
    #   colors = Polars::DataFrame.new(
    #     {
    #       "name" => ["black", "yellow", "blue"],
    #       "code" => ["\x00\x00\x00".b, "\xff\xff\x00".b, "\x00\x00\xff".b]
    #     }
    #   )
    #   colors.with_columns(
    #     Polars.col("code").bin.tail(2).alias("tail")
    #   )
    #   # =>
    #   # shape: (3, 3)
    #   # ┌────────┬─────────────────┬─────────────┐
    #   # │ name   ┆ code            ┆ tail        │
    #   # │ ---    ┆ ---             ┆ ---         │
    #   # │ str    ┆ binary          ┆ binary      │
    #   # ╞════════╪═════════════════╪═════════════╡
    #   # │ black  ┆ b"\x00\x00\x00" ┆ b"\x00\x00" │
    #   # │ yellow ┆ b"\xff\xff\x00" ┆ b"\xff\x00" │
    #   # │ blue   ┆ b"\x00\x00\xff" ┆ b"\x00\xff" │
    #   # └────────┴─────────────────┴─────────────┘
    def tail(n = 5)
      n_rbexpr = Utils.parse_into_expression(n, str_as_lit: false)
      Utils.wrap_expr(_rbexpr.bin_tail(n_rbexpr))
    end

    # Get the byte value at the given index.
    #
    # For example, index `0` would return the first byte of every binary value
    # and index `-1` would return the last byte of every binary value.
    # If an index is out of bounds, it will return a `None`.
    #
    # @param index [Object]
    #   Index to return per binary value
    # @param null_on_oob [Boolean]
    #   Behavior if an index is out of bounds:
    #
    #   * true -> set as null
    #   * false -> raise an error
    #
    # @return [Expr]
    #
    # @example
    #   df = Polars::DataFrame.new({"a" => ["\x01\x02\x03".b, "".b, "\x04\x05".b]})
    #   df.with_columns(get: Polars.col("a").bin.get(0, null_on_oob: true))
    #   # =>
    #   # shape: (3, 2)
    #   # ┌─────────────────┬──────┐
    #   # │ a               ┆ get  │
    #   # │ ---             ┆ ---  │
    #   # │ binary          ┆ u8   │
    #   # ╞═════════════════╪══════╡
    #   # │ b"\x01\x02\x03" ┆ 1    │
    #   # │ b""             ┆ null │
    #   # │ b"\x04\x05"     ┆ 4    │
    #   # └─────────────────┴──────┘
    def get(index, null_on_oob: false)
      index_rbexpr = Utils.parse_into_expression(index)
      Utils.wrap_expr(_rbexpr.bin_get(index_rbexpr, null_on_oob))
    end
  end
end
