package cache

import (
	"bytes"
	"io"

	"github.com/klauspost/compress/zstd"
)

// RFC 9659 caps the window of a zstd content coding at 8 MiB.
const zstdWindow = 8 << 20

var (
	zstdEncoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithWindowSize(zstdWindow))
	zstdDecoder, _ = zstd.NewReader(nil)
)

// Zstd returns body as one zstd frame.
func Zstd(body []byte) []byte {
	out := zstdEncoder.EncodeAll(body, make([]byte, 0, len(body)/8+64))
	// Byte budgets count capacity, so do not retain a mostly empty buffer.
	if cap(out)-len(out) > len(out)/8 {
		out = append(make([]byte, 0, len(out)), out...)
	}
	return out
}

// Packed returns the zstd frame that replaces the body, or nil when the entry
// holds the body itself.
func (e *Entry) Packed() []byte { return e.packed }

// Size returns the length of the uncompressed body.
func (e *Entry) Size() int {
	if e.packed != nil {
		return e.size
	}
	return len(e.body)
}

// WriteTo writes the uncompressed body without materializing a packed one.
func (e *Entry) WriteTo(w io.Writer) (int64, error) {
	if e.packed == nil {
		n, err := w.Write(e.body)
		return int64(n), err
	}
	dec, err := zstd.NewReader(bytes.NewReader(e.packed), zstd.WithDecoderConcurrency(1))
	if err != nil {
		return 0, err
	}
	defer dec.Close()
	return dec.WriteTo(w)
}

// ZstdBody is the zstd counterpart of GzipBody.
func (e *Entry) ZstdBody() []byte {
	e.zstdOnce.Do(func() { e.zstdBody = Zstd(e.body) })
	return e.zstdBody
}

func (e *Entry) retained() int64 { return int64(cap(e.body) + cap(e.packed)) }
