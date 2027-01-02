require "nats"
require "nats/jetstream"
require "sync"
require "queryflow-connectors"

module QueryFlow
  module Connectors
    # --------------------------------------------------------------------------
    # NATS & JetStream Streaming Connector (powered by jgaskins/nats)
    # --------------------------------------------------------------------------

    # High-throughput zero-DOM streaming JSON / NDJSON decoder directly into
    # off-GC `Arrow::RecordBatch`es, with 100% fallback parity to `PayloadDecoder`
    # on edge cases (malformed JSON, escapes, coercions, duplicate keys, nested types).
    #
    # ```
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    #   Arrow::Field.new("event", Arrow::DataType.utf8_view, nullable: false),
    # ])
    # batch = QueryFlow::Connectors::FastNatsJsonDecoder.decode(
    #   %({"id":1,"event":"click"}),
    #   schema,
    #   Arrow::MemoryPool.default,
    # )
    # batch.release
    # ```
    module FastNatsJsonDecoder
      extend self

      # Precomputed powers of 10 (`10^0`..`10^15`) for fast decimal fraction scaling.
      private POW10 = {
        1.0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7,
        1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
      }

      # Precomputed schema field metadata used for zero-allocation key matching during JSON decode.
      private struct FieldPlan
        # Pointer to the field's UTF-8 name bytes.
        getter name_ptr : Pointer(UInt8)
        # Byte length of the field's name.
        getter name_len : Int32
        # First byte of the field's name for fast mismatch rejection.
        getter first_byte : UInt8
        # Arrow `TypeKind` of the target column.
        getter kind : Arrow::TypeKind
        # Full `Arrow::DataType` of the target column.
        getter data_type : Arrow::DataType

        # Extracts pointer, length, and type metadata from `field`.
        def initialize(field : Arrow::Field)
          @name_ptr = field.name.to_unsafe
          @name_len = field.name.bytesize
          @first_byte = @name_len > 0 ? @name_ptr[0] : 0_u8
          @data_type = field.data_type
          @kind = field.data_type.kind
        end
      end

      # Decodes a JSON or NDJSON `payload` string directly into an `Arrow::RecordBatch`
      # matching `schema`, falling back to `PayloadDecoder` for complex/escaped inputs.
      def decode(
        payload : String,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        bytes = payload.to_slice
        result = try_decode(bytes, schema, pool)
        return result if result
        PayloadDecoder.decode(payload, schema, PayloadFormat::Json, pool)
      end

      # Decodes raw UTF-8 JSON/NDJSON `bytes` directly into an `Arrow::RecordBatch`
      # matching `schema`, falling back to `PayloadDecoder` when needed.
      def decode_bytes(
        bytes : Bytes,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        result = try_decode(bytes, schema, pool)
        return result if result
        PayloadDecoder.decode(String.new(bytes), schema, PayloadFormat::Json, pool)
      end

      # Returns `true` if `schema` has 1..64 scalar columns supported by the zero-DOM fast path.
      private def supported_schema?(schema : Arrow::Schema) : Bool
        return false if schema.size == 0 || schema.size > 64
        schema.fields.all? do |f|
          case f.data_type.kind
          when .int8?, .int16?, .int32?, .int64?,
               .uint8?, .uint16?, .uint32?, .uint64?,
               .float32?, .float64?, .boolean?, .utf8_view?
            true
          else
            false
          end
        end
      end

      # Returns `true` if byte `b` is JSON whitespace (space, LF, CR, or tab).
      @[AlwaysInline]
      private def ws?(b : UInt8) : Bool
        b == 0x20_u8 || b == 0x0A_u8 || b == 0x0D_u8 || b == 0x09_u8
      end

      # Advances `pos` past any JSON whitespace up to `limit`.
      @[AlwaysInline]
      private def skip_ws(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : Int32
        while pos < limit && ws?(ptr[pos])
          pos += 1
        end
        pos
      end

      # Matches a JSON key slice against `plans`, checking `expected` first for ordered objects.
      @[AlwaysInline]
      private def match_field(
        plans : Pointer(FieldPlan),
        ncols : Int32,
        expected : Int32,
        key_ptr : Pointer(UInt8),
        key_len : Int32,
      ) : Int32
        return -1 if key_len == 0
        fb = key_ptr[0]
        if expected < ncols
          fp = plans[expected]
          if fp.name_len == key_len && fp.first_byte == fb &&
             (key_len == 1 || Arrow::AlignedLibC.memcmp(fp.name_ptr.as(Void*), key_ptr.as(Void*), key_len.to_u64) == 0)
            return expected
          end
        end
        ncols.times do |i|
          next if i == expected
          fp = plans[i]
          if fp.name_len == key_len && fp.first_byte == fb &&
             (key_len == 1 || Arrow::AlignedLibC.memcmp(fp.name_ptr.as(Void*), key_ptr.as(Void*), key_len.to_u64) == 0)
            return i
          end
        end
        -1
      end

      # Scans a quoted JSON string with no escape sequences, returning `{start_ptr, len, next_pos}` or `-1` on escape/error.
      @[AlwaysInline]
      private def parse_unescaped_string(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : {Pointer(UInt8), Int32, Int32}
        # Expects ptr[pos] == '"'
        p = pos + 1
        start = p
        while p < limit
          b = ptr[p]
          if b == '"'.ord.to_u8
            return {ptr + start, p - start, p + 1}
          elsif b == '\\'.ord.to_u8 || b < 0x20_u8
            return {Pointer(UInt8).null, -1, -1}
          end
          p += 1
        end
        {Pointer(UInt8).null, -1, -1}
      end

      # Parses a signed 64-bit JSON integer token, returning `{value, next_pos}` or `-1` on overflow/float/error.
      @[AlwaysInline]
      private def parse_i64(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : {Int64, Int32}
        p = pos
        return {0_i64, -1} if p >= limit
        neg = false
        if ptr[p] == '-'.ord.to_u8
          neg = true
          p += 1
          return {0_i64, -1} if p >= limit
        end
        d0 = ptr[p] &- '0'.ord.to_u8
        return {0_i64, -1} if d0 > 9_u8
        if d0 == 0_u8 && p + 1 < limit && (ptr[p + 1] &- '0'.ord.to_u8) <= 9_u8
          return {0_i64, -1} # invalid leading zero
        end
        val = d0.to_i64
        digits = 1
        p += 1
        while p < limit
          d = ptr[p] &- '0'.ord.to_u8
          break if d > 9_u8
          digits += 1
          return {0_i64, -1} if digits > 18
          val = val * 10_i64 + d.to_i64
          p += 1
        end
        # Reject floats/exponents here so fallback handles float->int coercion cleanly
        if p < limit
          c = ptr[p]
          return {0_i64, -1} if c == '.'.ord.to_u8 || c == 'e'.ord.to_u8 || c == 'E'.ord.to_u8
        end
        {neg ? -val : val, p}
      end

      # Parses an unsigned 64-bit JSON integer token, returning `{value, next_pos}` or `-1` on overflow/float/error.
      @[AlwaysInline]
      private def parse_u64(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : {UInt64, Int32}
        p = pos
        return {0_u64, -1} if p >= limit
        d0 = ptr[p] &- '0'.ord.to_u8
        return {0_u64, -1} if d0 > 9_u8
        if d0 == 0_u8 && p + 1 < limit && (ptr[p + 1] &- '0'.ord.to_u8) <= 9_u8
          return {0_u64, -1}
        end
        val = d0.to_u64
        digits = 1
        p += 1
        while p < limit
          d = ptr[p] &- '0'.ord.to_u8
          break if d > 9_u8
          digits += 1
          return {0_u64, -1} if digits > 19
          val = val * 10_u64 + d.to_u64
          p += 1
        end
        if p < limit
          c = ptr[p]
          return {0_u64, -1} if c == '.'.ord.to_u8 || c == 'e'.ord.to_u8 || c == 'E'.ord.to_u8
        end
        {val, p}
      end

      # Parses a JSON number token as `Float64`, returning `{value, next_pos}` or `-1` on syntax error.
      @[AlwaysInline]
      private def parse_f64(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : {Float64, Int32}
        start = pos
        p = pos
        return {0.0, -1} if p >= limit
        neg = false
        if ptr[p] == '-'.ord.to_u8
          neg = true
          p += 1
          return {0.0, -1} if p >= limit
        end
        d0 = ptr[p] &- '0'.ord.to_u8
        return {0.0, -1} if d0 > 9_u8
        if d0 == 0_u8 && p + 1 < limit && (ptr[p + 1] &- '0'.ord.to_u8) <= 9_u8
          return {0.0, -1}
        end

        mantissa = d0.to_u64
        digits = 1
        p += 1
        while p < limit
          d = ptr[p] &- '0'.ord.to_u8
          break if d > 9_u8
          digits += 1
          mantissa = mantissa * 10_u64 + d.to_u64 if digits <= 15
          p += 1
        end

        frac_digits = 0
        if p < limit && ptr[p] == '.'.ord.to_u8
          p += 1
          return {0.0, -1} if p >= limit || (ptr[p] &- '0'.ord.to_u8) > 9_u8
          while p < limit
            d = ptr[p] &- '0'.ord.to_u8
            break if d > 9_u8
            digits += 1
            frac_digits += 1
            mantissa = mantissa * 10_u64 + d.to_u64 if digits <= 15
            p += 1
          end
        end

        has_exp = false
        if p < limit && (ptr[p] == 'e'.ord.to_u8 || ptr[p] == 'E'.ord.to_u8)
          has_exp = true
          p += 1
          p += 1 if p < limit && (ptr[p] == '+'.ord.to_u8 || ptr[p] == '-'.ord.to_u8)
          return {0.0, -1} if p >= limit || (ptr[p] &- '0'.ord.to_u8) > 9_u8
          while p < limit && (ptr[p] &- '0'.ord.to_u8) <= 9_u8
            p += 1
          end
        end

        if !has_exp && digits <= 15 && frac_digits <= 15
          v = frac_digits == 0 ? mantissa.to_f64 : (mantissa.to_f64 / POW10[frac_digits])
          {neg ? -v : v, p}
        else
          s = String.new(ptr + start, p - start)
          f = s.to_f64?
          return {0.0, -1} unless f
          {f, p}
        end
      end

      # Parses a JSON `true` or `false` literal, returning `{value, next_pos}` or `-1` on mismatch.
      @[AlwaysInline]
      private def parse_bool(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : {Bool, Int32}
        if pos + 4 <= limit && ptr[pos] == 't'.ord.to_u8 &&
           ptr[pos + 1] == 'r'.ord.to_u8 && ptr[pos + 2] == 'u'.ord.to_u8 && ptr[pos + 3] == 'e'.ord.to_u8
          return {true, pos + 4}
        elsif pos + 5 <= limit && ptr[pos] == 'f'.ord.to_u8 &&
              ptr[pos + 1] == 'a'.ord.to_u8 && ptr[pos + 2] == 'l'.ord.to_u8 &&
              ptr[pos + 3] == 's'.ord.to_u8 && ptr[pos + 4] == 'e'.ord.to_u8
          return {false, pos + 5}
        end
        {false, -1}
      end

      # Parses a JSON `null` literal, returning `next_pos` or `-1` on mismatch.
      @[AlwaysInline]
      private def parse_null(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : Int32
        if pos + 4 <= limit && ptr[pos] == 'n'.ord.to_u8 &&
           ptr[pos + 1] == 'u'.ord.to_u8 && ptr[pos + 2] == 'l'.ord.to_u8 && ptr[pos + 3] == 'l'.ord.to_u8
          return pos + 4
        end
        -1
      end

      # Skips over an arbitrary JSON value (used for unknown/unprojected fields), returning `next_pos` or `-1`.
      private def skip_json_value(ptr : Pointer(UInt8), pos : Int32, limit : Int32) : Int32
        return -1 if pos >= limit
        case ptr[pos]
        when '"'.ord.to_u8
          p = pos + 1
          while p < limit
            b = ptr[p]
            if b == '"'.ord.to_u8
              return p + 1
            elsif b == '\\'.ord.to_u8
              p += 2
              next
            end
            p += 1
          end
          -1
        when '{'.ord.to_u8
          p = skip_ws(ptr, pos + 1, limit)
          return p + 1 if p < limit && ptr[p] == '}'.ord.to_u8
          loop do
            return -1 if p >= limit || ptr[p] != '"'.ord.to_u8
            p = skip_json_value(ptr, p, limit)
            return -1 if p < 0
            p = skip_ws(ptr, p, limit)
            return -1 if p >= limit || ptr[p] != ':'.ord.to_u8
            p = skip_ws(ptr, p + 1, limit)
            p = skip_json_value(ptr, p, limit)
            return -1 if p < 0
            p = skip_ws(ptr, p, limit)
            return -1 if p >= limit
            if ptr[p] == ','.ord.to_u8
              p = skip_ws(ptr, p + 1, limit)
            elsif ptr[p] == '}'.ord.to_u8
              return p + 1
            else
              return -1
            end
          end
        when '['.ord.to_u8
          p = skip_ws(ptr, pos + 1, limit)
          return p + 1 if p < limit && ptr[p] == ']'.ord.to_u8
          loop do
            p = skip_json_value(ptr, p, limit)
            return -1 if p < 0
            p = skip_ws(ptr, p, limit)
            return -1 if p >= limit
            if ptr[p] == ','.ord.to_u8
              p = skip_ws(ptr, p + 1, limit)
            elsif ptr[p] == ']'.ord.to_u8
              return p + 1
            else
              return -1
            end
          end
        when 't'.ord.to_u8
          _, np = parse_bool(ptr, pos, limit)
          np
        when 'f'.ord.to_u8
          _, np = parse_bool(ptr, pos, limit)
          np
        when 'n'.ord.to_u8
          parse_null(ptr, pos, limit)
        else
          _, np = parse_f64(ptr, pos, limit)
          np
        end
      end

      # Attempts zero-DOM decoding of `bytes` into an `Arrow::RecordBatch`, returning `nil` to trigger fallback.
      private def try_decode(
        bytes : Bytes,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch?
        return nil unless supported_schema?(schema)
        ptr = bytes.to_unsafe
        limit = bytes.size
        pos = skip_ws(ptr, 0, limit)
        if pos >= limit
          return NdjsonCodec.parse_lines([] of String, schema, pool)
        end
        return nil unless ptr[pos] == '{'.ord.to_u8

        # Check quickly if there is a newline (multi-row NDJSON vs single-row JSON)
        has_nl = !LibC.memchr((ptr + pos).as(Void*), '\n'.ord, (limit - pos).to_u64).null?
        if !has_nl
          try_decode_single(ptr, pos, limit, schema, pool)
        else
          try_decode_multi(ptr, pos, limit, schema, pool)
        end
      end

      # Ultra-fast zero-builder path for single-object NATS messages (zero String/Hash/Builder allocations!).
      private def try_decode_single(
        ptr : Pointer(UInt8),
        start_pos : Int32,
        limit : Int32,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch?
        ncols = schema.size
        plans = uninitialized StaticArray(FieldPlan, 64)
        ncols.times { |i| plans[i] = FieldPlan.new(schema[i]) }
        plans_ptr = plans.to_unsafe

        # Stack-allocated value slots for 1 row (zero heap allocations during parse!)
        i64_vals = uninitialized StaticArray(Int64, 64)
        u64_vals = uninitialized StaticArray(UInt64, 64)
        f64_vals = uninitialized StaticArray(Float64, 64)
        bool_vals = uninitialized StaticArray(Bool, 64)
        str_ptrs = uninitialized StaticArray(Pointer(UInt8), 64)
        str_lens = uninitialized StaticArray(Int32, 64)

        seen_mask = 0_u64
        null_mask = 0_u64

        p = skip_ws(ptr, start_pos + 1, limit)
        expected = 0
        unless p < limit && ptr[p] == '}'.ord.to_u8
          loop do
            return nil if p >= limit || ptr[p] != '"'.ord.to_u8
            kptr, klen, p = parse_unescaped_string(ptr, p, limit)
            return nil if p < 0
            p = skip_ws(ptr, p, limit)
            return nil if p >= limit || ptr[p] != ':'.ord.to_u8
            p = skip_ws(ptr, p + 1, limit)
            return nil if p >= limit

            ci = match_field(plans_ptr, ncols, expected, kptr, klen)
            if ci >= 0
              bit = 1_u64 << ci
              return nil if (seen_mask & bit) != 0_u64 # duplicate key -> fallback
              seen_mask |= bit
              expected = ci + 1

              if ptr[p] == 'n'.ord.to_u8
                np = parse_null(ptr, p, limit)
                return nil if np < 0
                null_mask |= bit
                p = np
              else
                case plans_ptr[ci].kind
                when .int8?, .int16?, .int32?, .int64?
                  v, np = parse_i64(ptr, p, limit)
                  return nil if np < 0
                  case plans_ptr[ci].kind
                  when .int8?  then return nil if v < Int8::MIN || v > Int8::MAX
                  when .int16? then return nil if v < Int16::MIN || v > Int16::MAX
                  when .int32? then return nil if v < Int32::MIN || v > Int32::MAX
                  end
                  i64_vals[ci] = v
                  p = np
                when .uint8?, .uint16?, .uint32?, .uint64?
                  v, np = parse_u64(ptr, p, limit)
                  return nil if np < 0
                  case plans_ptr[ci].kind
                  when .uint8?  then return nil if v > UInt8::MAX
                  when .uint16? then return nil if v > UInt16::MAX
                  when .uint32? then return nil if v > UInt32::MAX
                  end
                  u64_vals[ci] = v
                  p = np
                when .float32?, .float64?
                  v, np = parse_f64(ptr, p, limit)
                  return nil if np < 0
                  f64_vals[ci] = v
                  p = np
                when .boolean?
                  v, np = parse_bool(ptr, p, limit)
                  return nil if np < 0
                  bool_vals[ci] = v
                  p = np
                when .utf8_view?
                  return nil if ptr[p] != '"'.ord.to_u8
                  vptr, vlen, np = parse_unescaped_string(ptr, p, limit)
                  return nil if np < 0
                  str_ptrs[ci] = vptr
                  str_lens[ci] = vlen
                  p = np
                else
                  return nil
                end
              end
            else
              p = skip_json_value(ptr, p, limit)
              return nil if p < 0
            end

            p = skip_ws(ptr, p, limit)
            return nil if p >= limit
            if ptr[p] == ','.ord.to_u8
              p = skip_ws(ptr, p + 1, limit)
            elsif ptr[p] == '}'.ord.to_u8
              break
            else
              return nil
            end
          end
        end

        p = skip_ws(ptr, p + 1, limit)
        return nil if p != limit # trailing tokens -> fallback

        # Pack ALL columns of this 1-row batch into ONE single off-GC AlignedBuffer slab!
        # This cuts MemoryPool locks, RawAllocations, and GC finalizer churn by N_cols (e.g. 4x).
        total_bytes = 0
        ncols.times do |ci|
          bit = 1_u64 << ci
          is_null = (seen_mask & bit) == 0_u64 || (null_mask & bit) != 0_u64
          fp = plans_ptr[ci]
          case fp.kind
          when .utf8_view?
            total_bytes += 16 # StringView (16 bytes, 8-byte aligned)
            if !is_null && str_lens[ci] > Arrow::StringView::INLINE_MAX_LEN
              total_bytes += (str_lens[ci] + 7) & ~7
            end
          else
            total_bytes += 8 # 8-byte aligned slot for primitive or boolean bitmap word
          end
          total_bytes += 8 if is_null # 1-word validity bitmap if null
        end

        slab = Arrow::AlignedBuffer.allocate(total_bytes, pool: pool, zero: true)
        base_ptr = slab.data_ptr
        cols = Array(Arrow::ColumnArray).new(ncols)
        off = 0
        begin
          ncols.times do |ci|
            bit = 1_u64 << ci
            is_null = (seen_mask & bit) == 0_u64 || (null_mask & bit) != 0_u64
            fp = plans_ptr[ci]
            dt = fp.data_type
            valid : Arrow::ValidityBitmap? = nil
            if is_null
              # Slab is zero-initialized, so bit 0 is already 0 (null)!
              valid = Arrow::ValidityBitmap.new(slab.slice(off, 8), 0, 1, 1)
              off += 8
            end

            case fp.kind
            when .int8?
              (base_ptr + off).as(Pointer(Int8))[0] = is_null ? 0_i8 : i64_vals[ci].to_i8!
              cols << Arrow::Int8Array.new(slab.slice(off, 1), 1, valid, dt)
              off += 8
            when .int16?
              (base_ptr + off).as(Pointer(Int16))[0] = is_null ? 0_i16 : i64_vals[ci].to_i16!
              cols << Arrow::Int16Array.new(slab.slice(off, 2), 1, valid, dt)
              off += 8
            when .int32?
              (base_ptr + off).as(Pointer(Int32))[0] = is_null ? 0_i32 : i64_vals[ci].to_i32!
              cols << Arrow::Int32Array.new(slab.slice(off, 4), 1, valid, dt)
              off += 8
            when .int64?
              (base_ptr + off).as(Pointer(Int64))[0] = is_null ? 0_i64 : i64_vals[ci]
              cols << Arrow::Int64Array.new(slab.slice(off, 8), 1, valid, dt)
              off += 8
            when .uint8?
              (base_ptr + off).as(Pointer(UInt8))[0] = is_null ? 0_u8 : u64_vals[ci].to_u8!
              cols << Arrow::UInt8Array.new(slab.slice(off, 1), 1, valid, dt)
              off += 8
            when .uint16?
              (base_ptr + off).as(Pointer(UInt16))[0] = is_null ? 0_u16 : u64_vals[ci].to_u16!
              cols << Arrow::UInt16Array.new(slab.slice(off, 2), 1, valid, dt)
              off += 8
            when .uint32?
              (base_ptr + off).as(Pointer(UInt32))[0] = is_null ? 0_u32 : u64_vals[ci].to_u32!
              cols << Arrow::UInt32Array.new(slab.slice(off, 4), 1, valid, dt)
              off += 8
            when .uint64?
              (base_ptr + off).as(Pointer(UInt64))[0] = is_null ? 0_u64 : u64_vals[ci]
              cols << Arrow::UInt64Array.new(slab.slice(off, 8), 1, valid, dt)
              off += 8
            when .float32?
              (base_ptr + off).as(Pointer(Float32))[0] = is_null ? 0.0_f32 : f64_vals[ci].to_f32
              cols << Arrow::Float32Array.new(slab.slice(off, 4), 1, valid, dt)
              off += 8
            when .float64?
              (base_ptr + off).as(Pointer(Float64))[0] = is_null ? 0.0_f64 : f64_vals[ci]
              cols << Arrow::Float64Array.new(slab.slice(off, 8), 1, valid, dt)
              off += 8
            when .boolean?
              base_ptr[off] = 1_u8 if !is_null && bool_vals[ci]
              cols << Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(slab.slice(off, 8), 0, 1), valid, 1)
              off += 8
            when .utf8_view?
              views_slice = slab.slice(off, 16)
              views_ptr = (base_ptr + off).as(Pointer(Arrow::StringView))
              off += 16
              data_bufs = [] of Arrow::AlignedBuffer
              if is_null
                views_ptr[0] = Arrow::StringView.new
              else
                slen = str_lens[ci]
                sptr = str_ptrs[ci]
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  views_ptr[0] = Arrow::StringView.make_inline(sptr, slen)
                else
                  Arrow::AlignedLibC.memcpy((base_ptr + off).as(Void*), sptr.as(Void*), slen.to_u64)
                  data_bufs << slab.slice(off, slen)
                  views_ptr[0] = Arrow::StringView.make_outline(sptr, slen, 0, 0)
                  off += (slen + 7) & ~7
                end
              end
              cols << Arrow::Utf8ViewArray.new(views_slice, data_bufs, 1, valid)
            else
              valid.try(&.release)
              cols.each(&.release)
              return nil
            end
          end
          Arrow::RecordBatch.new(schema, cols, 1, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        ensure
          slab.release
        end
      end

      # Lightweight growable column writer for multi-row NDJSON streaming decode.
      private class FastBoolBuilder
        # Number of boolean elements appended so far.
        getter length : Int32 = 0
        @bits : Arrow::AlignedBuffer
        @cap_bits : Int32
        @validity : Arrow::ValidityBitmapBuilder
        @pool : Arrow::MemoryPool

        # Allocates bit and validity buffers with space for at least `initial_cap` booleans.
        def initialize(initial_cap : Int32, @pool : Arrow::MemoryPool)
          words = Arrow::ValidityBitmap.words_for_bits(Math.max(64, initial_cap))
          @bits = Arrow::AlignedBuffer.allocate(words * 8, pool: @pool, zero: true)
          @cap_bits = words * 64
          @validity = Arrow::ValidityBitmapBuilder.new(initial_cap, pool: @pool)
        end

        # Appends a non-null boolean value `v`.
        @[AlwaysInline]
        def append(v : Bool) : Nil
          grow if @length >= @cap_bits
          @bits.data_ptr[@length >> 3] |= (1_u8 << (@length & 7)) if v
          @validity.append(true)
          @length += 1
        end

        # Appends a null boolean slot.
        @[AlwaysInline]
        def append_null : Nil
          grow if @length >= @cap_bits
          @validity.append(false)
          @length += 1
        end

        # Transfers ownership of the accumulated buffers into a finalized `Arrow::BooleanArray`.
        def finish : Arrow::BooleanArray
          len = @length
          @length = 0
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(@bits, 0, len), @validity.finish, len)
        end

        # Releases the underlying off-GC buffers without finalizing.
        def release : Nil
          @bits.release
          @validity.release
        end

        # Doubles the bit buffer capacity while preserving previously appended bits.
        private def grow : Nil
          new_words = Arrow::ValidityBitmap.words_for_bits(@cap_bits * 2)
          new_buf = Arrow::AlignedBuffer.allocate(new_words * 8, pool: @pool, zero: true)
          old_bytes = Arrow::ValidityBitmap.bytes_for_bits(@length)
          Arrow::AlignedLibC.memcpy(new_buf.data_ptr.as(Void*), @bits.data_ptr.as(Void*), old_bytes.to_u64) if old_bytes > 0
          @bits.release
          @bits = new_buf
          @cap_bits = new_words * 64
        end
      end

      # Union of typed columnar builders used by the multi-row NDJSON fast-path decoder.
      private alias FastColBuilder = Arrow::PrimitiveArrayBuilder(Int8) |
                                     Arrow::PrimitiveArrayBuilder(Int16) |
                                     Arrow::PrimitiveArrayBuilder(Int32) |
                                     Arrow::PrimitiveArrayBuilder(Int64) |
                                     Arrow::PrimitiveArrayBuilder(UInt8) |
                                     Arrow::PrimitiveArrayBuilder(UInt16) |
                                     Arrow::PrimitiveArrayBuilder(UInt32) |
                                     Arrow::PrimitiveArrayBuilder(UInt64) |
                                     Arrow::PrimitiveArrayBuilder(Float32) |
                                     Arrow::PrimitiveArrayBuilder(Float64) |
                                     FastBoolBuilder |
                                     Arrow::Utf8ViewArrayBuilder

      # Decodes a multi-row NDJSON buffer directly into columnar builders, returning `nil` on fallback.
      private def try_decode_multi(
        ptr : Pointer(UInt8),
        start_pos : Int32,
        limit : Int32,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch?
        # Estimate row count by counting '\n' bytes in a tight loop
        nl_count = 0
        scan = start_pos
        while scan < limit
          nl_count += 1 if ptr[scan] == '\n'.ord.to_u8
          scan += 1
        end
        est_rows = Math.max(16, nl_count + 1)

        ncols = schema.size
        plans = uninitialized StaticArray(FieldPlan, 64)
        ncols.times { |i| plans[i] = FieldPlan.new(schema[i]) }
        plans_ptr = plans.to_unsafe

        builders = Array(FastColBuilder).new(ncols)
        begin
          ncols.times do |ci|
            dt = plans_ptr[ci].data_type
            b : FastColBuilder = case dt.kind
            when .int8?      then Arrow::PrimitiveArrayBuilder(Int8).new(est_rows, pool: pool, data_type: dt)
            when .int16?     then Arrow::PrimitiveArrayBuilder(Int16).new(est_rows, pool: pool, data_type: dt)
            when .int32?     then Arrow::PrimitiveArrayBuilder(Int32).new(est_rows, pool: pool, data_type: dt)
            when .int64?     then Arrow::PrimitiveArrayBuilder(Int64).new(est_rows, pool: pool, data_type: dt)
            when .uint8?     then Arrow::PrimitiveArrayBuilder(UInt8).new(est_rows, pool: pool, data_type: dt)
            when .uint16?    then Arrow::PrimitiveArrayBuilder(UInt16).new(est_rows, pool: pool, data_type: dt)
            when .uint32?    then Arrow::PrimitiveArrayBuilder(UInt32).new(est_rows, pool: pool, data_type: dt)
            when .uint64?    then Arrow::PrimitiveArrayBuilder(UInt64).new(est_rows, pool: pool, data_type: dt)
            when .float32?   then Arrow::PrimitiveArrayBuilder(Float32).new(est_rows, pool: pool, data_type: dt)
            when .float64?   then Arrow::PrimitiveArrayBuilder(Float64).new(est_rows, pool: pool, data_type: dt)
            when .boolean?   then FastBoolBuilder.new(est_rows, pool)
            when .utf8_view? then Arrow::Utf8ViewArrayBuilder.new(est_rows, pool: pool)
            else
              builders.each(&.release)
              return nil
            end
            builders << b
          end

          b_ptr = builders.to_unsafe
          p = start_pos
          row_count = 0
          all_mask = ncols == 64 ? UInt64::MAX : ((1_u64 << ncols) - 1_u64)

          while p < limit
            p = skip_ws(ptr, p, limit)
            break if p >= limit
            if ptr[p] != '{'.ord.to_u8
              builders.each(&.release)
              return nil
            end

            p = skip_ws(ptr, p + 1, limit)
            seen_mask = 0_u64
            expected = 0

            unless p < limit && ptr[p] == '}'.ord.to_u8
              loop do
                if p >= limit || ptr[p] != '"'.ord.to_u8
                  builders.each(&.release)
                  return nil
                end
                kptr, klen, p = parse_unescaped_string(ptr, p, limit)
                if p < 0
                  builders.each(&.release)
                  return nil
                end
                p = skip_ws(ptr, p, limit)
                if p >= limit || ptr[p] != ':'.ord.to_u8
                  builders.each(&.release)
                  return nil
                end
                p = skip_ws(ptr, p + 1, limit)
                if p >= limit
                  builders.each(&.release)
                  return nil
                end

                ci = match_field(plans_ptr, ncols, expected, kptr, klen)
                if ci >= 0
                  bit = 1_u64 << ci
                  if (seen_mask & bit) != 0_u64
                    builders.each(&.release)
                    return nil
                  end
                  seen_mask |= bit
                  expected = ci + 1
                  b = b_ptr[ci]

                  if ptr[p] == 'n'.ord.to_u8
                    np = parse_null(ptr, p, limit)
                    if np < 0
                      builders.each(&.release)
                      return nil
                    end
                    b.append_null
                    p = np
                  else
                    case b
                    when Arrow::PrimitiveArrayBuilder(Int64)
                      v, np = parse_i64(ptr, p, limit)
                      if np < 0
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v)
                      p = np
                    when Arrow::PrimitiveArrayBuilder(Float64)
                      v, np = parse_f64(ptr, p, limit)
                      if np < 0
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v)
                      p = np
                    when Arrow::Utf8ViewArrayBuilder
                      if ptr[p] != '"'.ord.to_u8
                        builders.each(&.release)
                        return nil
                      end
                      vptr, vlen, np = parse_unescaped_string(ptr, p, limit)
                      if np < 0
                        builders.each(&.release)
                        return nil
                      end
                      b.append_bytes(Bytes.new(vptr, vlen))
                      p = np
                    when FastBoolBuilder
                      v, np = parse_bool(ptr, p, limit)
                      if np < 0
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v)
                      p = np
                    when Arrow::PrimitiveArrayBuilder(Int32)
                      v, np = parse_i64(ptr, p, limit)
                      if np < 0 || v < Int32::MIN || v > Int32::MAX
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v.to_i32!)
                      p = np
                    when Arrow::PrimitiveArrayBuilder(Int16)
                      v, np = parse_i64(ptr, p, limit)
                      if np < 0 || v < Int16::MIN || v > Int16::MAX
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v.to_i16!)
                      p = np
                    when Arrow::PrimitiveArrayBuilder(Int8)
                      v, np = parse_i64(ptr, p, limit)
                      if np < 0 || v < Int8::MIN || v > Int8::MAX
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v.to_i8!)
                      p = np
                    when Arrow::PrimitiveArrayBuilder(UInt64)
                      v, np = parse_u64(ptr, p, limit)
                      if np < 0
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v)
                      p = np
                    when Arrow::PrimitiveArrayBuilder(UInt32)
                      v, np = parse_u64(ptr, p, limit)
                      if np < 0 || v > UInt32::MAX
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v.to_u32!)
                      p = np
                    when Arrow::PrimitiveArrayBuilder(UInt16)
                      v, np = parse_u64(ptr, p, limit)
                      if np < 0 || v > UInt16::MAX
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v.to_u16!)
                      p = np
                    when Arrow::PrimitiveArrayBuilder(UInt8)
                      v, np = parse_u64(ptr, p, limit)
                      if np < 0 || v > UInt8::MAX
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v.to_u8!)
                      p = np
                    when Arrow::PrimitiveArrayBuilder(Float32)
                      v, np = parse_f64(ptr, p, limit)
                      if np < 0
                        builders.each(&.release)
                        return nil
                      end
                      b.append(v.to_f32)
                      p = np
                    end
                  end
                else
                  p = skip_json_value(ptr, p, limit)
                  if p < 0
                    builders.each(&.release)
                    return nil
                  end
                end

                p = skip_ws(ptr, p, limit)
                if p >= limit
                  builders.each(&.release)
                  return nil
                end
                if ptr[p] == ','.ord.to_u8
                  p = skip_ws(ptr, p + 1, limit)
                elsif ptr[p] == '}'.ord.to_u8
                  break
                else
                  builders.each(&.release)
                  return nil
                end
              end
            end

            p += 1 # consume '}'

            # Append nulls for any columns missing in this row
            missing = all_mask & ~seen_mask
            while missing != 0_u64
              ci = missing.trailing_zeros_count
              b_ptr[ci].append_null
              missing &= missing - 1_u64
            end

            row_count += 1
          end

          cols = Array(Arrow::ColumnArray).new(ncols)
          begin
            ncols.times do |ci|
              cols << b_ptr[ci].finish.as(Arrow::ColumnArray)
            end
            builders.clear
            Arrow::RecordBatch.new(schema, cols, row_count, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        rescue ex
          builders.each(&.release)
          raise ex
        end
      end
    end

    # Lightweight adapter for decoding `NATS::Message` / `NATS::JetStream::Message`
    # payloads into off-GC `RecordBatch`es and bridging subscription callbacks to
    # QueryFlow `StreamSender`s.
    #
    # ```
    # batch = QueryFlow::Connectors::NatsMessageAdapter.decode_payload(
    #   %({"id":42,"event":"signup"}),
    #   schema,
    #   QueryFlow::Connectors::PayloadFormat::Json,
    # )
    # batch.release
    # ```
    module NatsMessageAdapter
      extend self

      # Decodes a Core `NATS::Message` into an `Arrow::RecordBatch`.
      def decode(
        msg : NATS::Message,
        schema : Arrow::Schema,
        format : PayloadFormat = PayloadFormat::Json,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        if format.json?
          FastNatsJsonDecoder.decode(msg.data_string, schema, pool)
        else
          PayloadDecoder.decode(msg.data_string, schema, format, pool)
        end
      end

      # Decodes a `NATS::JetStream::Message` into an `Arrow::RecordBatch`.
      def decode(
        msg : NATS::JetStream::Message,
        schema : Arrow::Schema,
        format : PayloadFormat = PayloadFormat::Json,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        if format.json?
          FastNatsJsonDecoder.decode(msg.data_string, schema, pool)
        else
          PayloadDecoder.decode(msg.data_string, schema, format, pool)
        end
      end

      # Decodes a raw `String` or `Bytes` message payload using `format`.
      def decode_payload(
        payload : String | Bytes,
        schema : Arrow::Schema,
        format : PayloadFormat = PayloadFormat::Json,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Arrow::RecordBatch
        if format.json?
          if payload.is_a?(String)
            FastNatsJsonDecoder.decode(payload, schema, pool)
          else
            FastNatsJsonDecoder.decode_bytes(payload, schema, pool)
          end
        else
          str = payload.is_a?(String) ? payload : String.new(payload)
          PayloadDecoder.decode(str, schema, format, pool)
        end
      end

      # Builds a callback bridging `NATS::Message` delivery directly into a
      # `StreamSender` with automatic batch release on early cancellation.
      def bridge_callback(
        schema : Arrow::Schema,
        sender : StreamSender,
        pool : Arrow::MemoryPool,
        format : PayloadFormat = PayloadFormat::Json,
      ) : Proc(NATS::Message, Nil)
        ->(msg : NATS::Message) do
          return if sender.cancelled?
          batch = decode(msg, schema, format, pool)
          if batch.empty?
            batch.release
          else
            sender.send(batch)
          end
        end
      end
    end

    # Unbounded streaming `TableProvider` subscribing to a NATS subject (or
    # JetStream push consumer / subject) via `jgaskins/nats` `NATS::Client`.
    #
    # Supports JSON/NDJSON (`PayloadFormat::Json`) and Debezium CDC
    # (`PayloadFormat::DebeziumCdc`) payloads, optional queue groups for load
    # balancing, and automatic JetStream message acknowledgement (`auto_ack`).
    #
    # ```
    # require "queryflow-nats"
    #
    # nats = NATS::Client.new(URI.parse("nats://127.0.0.1:4222"))
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    #   Arrow::Field.new("event", Arrow::DataType.utf8_view, nullable: false),
    # ])
    # source = QueryFlow::Connectors::NatsSourceTable.new(nats, "events.clicks", schema)
    # session = QueryFlow::Session.new
    # session.register_table("clicks", source)
    # ```
    class NatsSourceTable
      include TableProvider

      # Underlying NATS client connection used to create subscriptions.
      getter client : NATS::Client
      # NATS subject (or wildcard pattern) subscribed to by this source.
      getter subject : String
      # Target Arrow schema for decoded message rows.
      getter schema : Arrow::Schema
      # Payload encoding format (`PayloadFormat::Json` or `PayloadFormat::DebeziumCdc`).
      getter format : PayloadFormat
      # Optional NATS queue group name for load-balanced message consumption.
      getter queue_group : String?
      # Returns `true` when subscribing via NATS JetStream rather than Core NATS.
      getter? jetstream : Bool
      # Returns `true` when JetStream messages are acknowledged automatically after acceptance.
      getter? auto_ack : Bool
      # Optional pre-configured JetStream push consumer to bind to instead of `subject`.
      getter jetstream_consumer : NATS::JetStream::Consumer?

      # Creates a NATS/JetStream streaming `TableProvider` over `subject`.
      def initialize(
        @client : NATS::Client,
        @subject : String,
        @schema : Arrow::Schema,
        @format : PayloadFormat = PayloadFormat::Json,
        @queue_group : String? = nil,
        @jetstream : Bool = false,
        @auto_ack : Bool = true,
        @jetstream_consumer : NATS::JetStream::Consumer? = nil,
      )
      end

      # Always returns `Boundedness::Unbounded` (bounded scans occur when a
      # `LIMIT` / `fetch` is pushed down to `NatsScanExec`).
      def boundedness : Boundedness
        Boundedness::Unbounded
      end

      # Produces a `NatsScanExec` physical plan with optional column `projection`
      # and row-count `fetch` limit pushdown.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        NatsScanExec.new(
          @client,
          @subject,
          @schema,
          @format,
          @queue_group,
          @jetstream,
          @auto_ack,
          @jetstream_consumer,
          projection,
          fetch,
        )
      end
    end

    # Physical scan operator for `NatsSourceTable`.
    #
    # Subscribes to a Core NATS subject or JetStream consumer on partition 0,
    # decodes incoming payloads into off-GC `Arrow::RecordBatch`es, and enforces
    # optional column projection and `fetch` row-limit pushdown.
    #
    # ```
    # exec = QueryFlow::Connectors::NatsScanExec.new(
    #   nats,
    #   "events.clicks",
    #   schema,
    #   fetch: 100_i64,
    # )
    # stream = exec.execute(0, QueryFlow::TaskContext.new)
    # stream.close
    # ```
    class NatsScanExec < ExecutionPlan
      # Underlying NATS client connection used for the subscription.
      getter client : NATS::Client
      # NATS subject (or wildcard pattern) being scanned.
      getter subject : String
      # Unprojected source table schema prior to applying `#projection`.
      getter full_schema : Arrow::Schema
      # Output Arrow schema emitted by this scan (projected if `#projection` is set).
      getter schema : Arrow::Schema
      # Payload encoding format used to decode each message.
      getter format : PayloadFormat
      # Optional NATS queue group name for load-balanced consumption.
      getter queue_group : String?
      # Returns `true` when subscribing via NATS JetStream rather than Core NATS.
      getter? jetstream : Bool
      # Returns `true` when JetStream messages are acknowledged automatically after acceptance.
      getter? auto_ack : Bool
      # Optional pre-configured JetStream push consumer bound to this scan.
      getter jetstream_consumer : NATS::JetStream::Consumer?
      # Optional column projection indices applied to `#full_schema`.
      getter projection : Array(Int32)?
      # Optional maximum row count pushed down from a `LIMIT` clause.
      getter fetch : Int64?

      # Creates a physical NATS/JetStream scan operator over `subject`.
      def initialize(
        @client : NATS::Client,
        @subject : String,
        @full_schema : Arrow::Schema,
        @format : PayloadFormat = PayloadFormat::Json,
        @queue_group : String? = nil,
        @jetstream : Bool = false,
        @auto_ack : Bool = true,
        @jetstream_consumer : NATS::JetStream::Consumer? = nil,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Returns `Boundedness::Bounded` when `#fetch` is set, or `Boundedness::Unbounded` otherwise.
      def boundedness : Boundedness
        @fetch ? Boundedness::Bounded : Boundedness::Unbounded
      end

      # Returns an empty array because `NatsScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Starts the NATS/JetStream subscription for `partition` (must be `0`) and
      # returns a streaming `RecordBatchStream`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("NatsScanExec only has 1 partition, got #{partition}") unless partition == 0
        NatsStream.new(
          @client,
          @subject,
          @schema,
          @format,
          @queue_group,
          @jetstream,
          @auto_ack,
          @jetstream_consumer,
          @fetch,
          context,
        )
      end

      # Formats a human-readable plan description for `EXPLAIN` output.
      def describe(io : IO, indent : Int32 = 0) : Nil
        kind = @jetstream || @jetstream_consumer ? "jetstream" : "core"
        parts = ["NatsScanExec: #{@subject.inspect} mode=#{kind} format=#{@format}"]
        if qg = @queue_group
          parts << "queue_group=#{qg.inspect}"
        end
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # Live `RecordBatchStream` backed by an active Core NATS or JetStream subscription.
      private class NatsStream < RecordBatchStream
        # Output Arrow schema emitted by this stream.
        getter schema : Arrow::Schema

        @client : NATS::Client
        @channel : Channel(StreamMessage)
        @cancellation : CancellationToken
        @closed = Atomic(Bool).new(false)
        @in_flight = Atomic(Int32).new(0)
        @emitted = Atomic(Int64).new(0_i64)
        @sub_mutex = Sync::Mutex.new
        @drain_ch = Channel(Nil).new(1)
        @subscription : NATS::Subscription? = nil

        # Subscribes to the NATS subject or JetStream consumer and flushes the SUB command.
        def initialize(
          @client : NATS::Client,
          subject : String,
          @schema : Arrow::Schema,
          format : PayloadFormat,
          queue_group : String?,
          jetstream : Bool,
          auto_ack : Bool,
          jetstream_consumer : NATS::JetStream::Consumer?,
          fetch : Int64?,
          context : TaskContext,
        )
          @channel = Channel(StreamMessage).new(context.channel_capacity)
          @cancellation = ScopedCancellationToken.new(context.cancellation)
          sender = StreamSender.new(@channel, @cancellation)
          pool = context.memory_pool

          sub = if consumer = jetstream_consumer
                  @client.jetstream.subscribe(consumer) do |js_msg, _|
                    handle_payload(js_msg.data_string, format, fetch, sender, pool) do
                      @client.jetstream.ack(js_msg) if auto_ack
                    end
                  end
                elsif jetstream
                  @client.jetstream.subscribe(subject, queue_group: queue_group) do |js_msg, _|
                    handle_payload(js_msg.data_string, format, fetch, sender, pool) do
                      @client.jetstream.ack(js_msg) if auto_ack
                    end
                  end
                else
                  @client.subscribe(subject, queue_group: queue_group) do |msg, _|
                    handle_payload(msg.data_string, format, fetch, sender, pool) { }
                  end
                end

          @sub_mutex.synchronize do
            if @closed.get || @cancellation.cancelled?
              unsubscribe_safe(sub)
            else
              @subscription = sub
            end
          end

          # Synchronize SUB registration with the NATS server (PING/PONG RTT) so
          # publishers on other connections cannot race ahead of the subscription.
          begin
            @client.flush
          rescue
            @client.flush! rescue nil
          end
        end

        # Receives the next decoded `StreamMessage` from the subscription channel.
        def next_message : StreamMessage
          return EndOfStream.new if @closed.get

          msg = @channel.receive?
          return EndOfStream.new if msg.nil?

          if msg.is_a?(StreamError)
            close
            raise msg.exception
          end

          if msg.is_a?(EndOfStream)
            close
            return msg
          end

          msg
        end

        # Unsubscribes, drains buffered batches, and waits for in-flight callbacks to finish.
        def close : Nil
          return if @closed.swap(true)

          @cancellation.cancel
          sub = @sub_mutex.synchronize do
            s = @subscription
            @subscription = nil
            s
          end
          unsubscribe_safe(sub) if sub

          @channel.close
          drain_channel

          # Wait for any in-flight subscription callback to finish releasing its batch.
          if @in_flight.get > 0
            deadline = Time.instant + 2.seconds
            while @in_flight.get > 0
              remaining = deadline - Time.instant
              break if remaining <= Time::Span.zero
              select
              when @drain_ch.receive?
              when timeout(remaining)
                break
              end
            end
          end
          drain_channel
        end

        # Best-effort unsubscribe and flush for `sub`, ignoring transport errors on shutdown.
        private def unsubscribe_safe(sub : NATS::Subscription) : Nil
          @client.unsubscribe(sub) rescue nil
          @client.flush! rescue nil
        end

        # Releases any remaining `Arrow::RecordBatch`es buffered in `@channel`.
        private def drain_channel : Nil
          while (queued = @channel.receive?)
            queued.release if queued.is_a?(Arrow::RecordBatch)
          end
        end

        # Decodes an incoming message payload, enforces `fetch`, sends it downstream, and invokes `on_accepted`.
        private def handle_payload(
          payload : String,
          format : PayloadFormat,
          fetch : Int64?,
          sender : StreamSender,
          pool : Arrow::MemoryPool,
          &on_accepted : -> Nil
        ) : Nil
          @in_flight.add(1)
          begin
            return if @closed.get || sender.cancelled?
            if fetch && @emitted.get >= fetch
              return
            end

            batch = if format.json?
                      FastNatsJsonDecoder.decode(payload, @schema, pool)
                    else
                      PayloadDecoder.decode(payload, @schema, format, pool)
                    end
            if batch.empty?
              batch.release
              on_accepted.call
              return
            end

            if fetch
              cur = @emitted.get
              remaining = (fetch - cur).to_i32
              if remaining <= 0
                batch.release
                return
              end
              if batch.row_count > remaining
                sliced = batch.slice(0, remaining)
                batch.release
                batch = sliced
              end
            end

            rows = batch.row_count.to_i64
            if sender.send(batch)
              on_accepted.call
              new_total = @emitted.add(rows) + rows
              if fetch && new_total >= fetch
                begin
                  @channel.send(EndOfStream.new)
                rescue Channel::ClosedError
                end
              end
            end
          rescue ex
            unless @closed.get || sender.cancelled?
              begin
                @channel.send(StreamError.new(ex))
              rescue Channel::ClosedError
              end
            end
          ensure
            if @in_flight.sub(1) == 1 && @closed.get
              select
              when @drain_ch.send(nil)
              else
              end
            end
          end
        end
      end
    end

    # Consumes a `RecordBatchStream` and publishes rows (individually as JSON
    # messages, or per-batch as NDJSON when `batch_mode: true`) to a NATS
    # subject via `NATS::Client#publish`, releasing every batch cleanly.
    #
    # ```
    # sink = QueryFlow::Connectors::NatsSink.new(nats, "events.filtered", batch_mode: false)
    # written = sink.write_stream(session.execute_stream(session.sql("SELECT id, event FROM clicks LIMIT 10")))
    # ```
    class NatsSink
      # Underlying NATS client connection used to publish messages.
      getter client : NATS::Client
      # Destination NATS subject for published messages.
      getter subject : String
      # Returns `true` when each `RecordBatch` is published as a single NDJSON message instead of one message per row.
      getter? batch_mode : Bool
      # Returns `true` when `NATS::Client#flush` is invoked after draining the stream.
      getter? flush : Bool

      # Creates a `NatsSink` publishing to `subject` via `client`.
      def initialize(
        @client : NATS::Client,
        @subject : String,
        @batch_mode : Bool = false,
        @flush : Bool = true,
      )
      end

      # Drains `stream`, publishing each row (or NDJSON batch when `batch_mode`
      # is `true`) to `#subject`, releasing every `RecordBatch`, and returning
      # the total number of rows published.
      def write_stream(stream : RecordBatchStream) : Int64
        written = 0_i64
        stream.each_batch do |batch|
          begin
            next if batch.empty?
            if @batch_mode
              payload = String.build { |io| NdjsonCodec.write_batch(io, batch) }
              @client.publish(@subject, payload)
              written += batch.row_count
            else
              if sel = batch.selection
                sel_ptr = sel.indices_ptr
                sel.length.times do |k|
                  r = sel_ptr[k].to_i32
                  @client.publish(@subject, NdjsonCodec.row_to_json(batch, r))
                  written += 1
                end
              else
                batch.physical_row_count.times do |r|
                  @client.publish(@subject, NdjsonCodec.row_to_json(batch, r))
                  written += 1
                end
              end
            end
          ensure
            batch.release
          end
        end
        @client.flush if @flush
        written
      end

      # Convenience class-level wrapper constructing a `NatsSink` and invoking `#write_stream`.
      #
      # ```
      # written = QueryFlow::Connectors::NatsSink.write_stream(
      #   session.execute_stream(session.sql("SELECT id, event FROM clicks LIMIT 10")),
      #   nats,
      #   "events.filtered",
      #   batch_mode: true,
      # )
      # ```
      def self.write_stream(
        stream : RecordBatchStream,
        client : NATS::Client,
        subject : String,
        batch_mode : Bool = false,
        flush : Bool = true,
      ) : Int64
        new(client, subject, batch_mode: batch_mode, flush: flush).write_stream(stream)
      end
    end
  end
end
