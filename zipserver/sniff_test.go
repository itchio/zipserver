package zipserver

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"strings"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 480x320 stage: 5 bit field size (15), then xmin, xmax, ymin, ymax in twips
var swfRect480x320 = []byte{120, 0, 4, 176, 0, 0, 12, 128, 0, 0, 30, 2}

// stage with nbits=31 and each field at its signed extreme, ~107M px square
var swfRectHuge = swfPackRect(31, -1<<30, 1<<30-1, -1<<30, 1<<30-1)

// swfPackRect builds a RECT from a field size and signed twips coordinates
func swfPackRect(nbits uint, fields ...int64) []byte {
	var bits []byte
	push := func(value uint64, count uint) {
		for i := count; i > 0; i-- {
			bits = append(bits, byte(value>>(i-1))&1)
		}
	}
	push(uint64(nbits), 5)
	for _, f := range fields {
		push(uint64(f)&(1<<nbits-1), nbits)
	}
	out := make([]byte, (len(bits)+7)/8)
	for i, b := range bits {
		out[i/8] |= b << (7 - i%8)
	}
	return out
}

func swfHeader(signature string, version byte) []byte {
	return append([]byte(signature), version, 0, 0, 0, 0)
}

func zlibCompress(t *testing.T, data []byte) []byte {
	var buf bytes.Buffer
	w := zlib.NewWriter(&buf)
	_, err := w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestSniffMetadata_UncompressedSWF(t *testing.T) {
	head := append(swfHeader("FWS", 10), swfRect480x320...)
	head = append(head, []byte("trailing frame data")...)

	assert.Equal(t, map[string]any{
		"Format":  "swf",
		"Version": 10,
		"Width":   480,
		"Height":  320,
	}, SniffMetadata(head))
}

func TestSniffMetadata_CompressedSWF(t *testing.T) {
	body := append(append([]byte{}, swfRect480x320...), []byte(strings.Repeat("padding", 200))...)
	head := append(swfHeader("CWS", 15), zlibCompress(t, body)...)

	// only the leading bytes are available at sniff time
	head = head[:min(len(head), 128)]

	assert.Equal(t, map[string]any{
		"Format":      "swf",
		"Version":     15,
		"Compression": "zlib",
		"Width":       480,
		"Height":      320,
	}, SniffMetadata(head))
}

func TestSniffMetadata_LZMASWFHasNoSize(t *testing.T) {
	head := append(swfHeader("ZWS", 13), []byte("lzma stream")...)

	assert.Equal(t, map[string]any{
		"Format":      "swf",
		"Version":     13,
		"Compression": "lzma",
	}, SniffMetadata(head))
}

func TestSniffMetadata_MalformedSWF(t *testing.T) {
	valid := append(swfHeader("CWS", 15), zlibCompress(t, swfRect480x320)...)

	cases := map[string][]byte{
		"garbage body":     append(swfHeader("CWS", 15), bytes.Repeat([]byte{255, 0, 170}, 300)...),
		"zlib header only": valid[:10],
		"truncated stream": valid[:14],
		"zero bytes":       append(swfHeader("CWS", 15), make([]byte, 1000)...),
		"compressed empty": append(swfHeader("CWS", 15), zlibCompress(t, nil)...),
		"rect too short":   append(swfHeader("FWS", 15), 120, 0, 4),
		"zero size stage":  append(swfHeader("FWS", 15), 0, 0, 0, 0, 0, 0, 0, 0),
		"header only":      swfHeader("FWS", 15),
		// nbits=31, xmin=-2^30, xmax=2^30-1, ymin=-2^30, ymax=2^30-1
		"oversized stage":    append(swfHeader("FWS", 15), swfRectHuge...),
		"compressed 3 bytes": append(swfHeader("CWS", 15), zlibCompress(t, []byte("abc"))...),
	}

	for name, head := range cases {
		t.Run(name, func(t *testing.T) {
			metadata := SniffMetadata(head)
			require.NotNil(t, metadata)
			assert.Equal(t, "swf", metadata["Format"])
			assert.NotContains(t, metadata, "Width")
			assert.NotContains(t, metadata, "Height")
		})
	}
}

func TestSniffMetadata_NotSWF(t *testing.T) {
	assert.Nil(t, SniffMetadata(nil))
	assert.Nil(t, SniffMetadata([]byte("FW")))
	assert.Nil(t, SniffMetadata([]byte("<!doctype html><html></html>")))
	assert.Nil(t, SniffMetadata([]byte("PK\x03\x04 not a swf but a zip")))
}

func TestSWFPackRect(t *testing.T) {
	assert.True(t, bytes.HasPrefix(swfRect480x320, swfPackRect(15, 0, 480*20, 0, 320*20)))
}

func TestSniffMetadata_MaxStage(t *testing.T) {
	head := append(swfHeader("FWS", 15), swfPackRect(31, 0, 8192*20, 0, 8192*20)...)
	metadata := SniffMetadata(head)
	assert.Equal(t, 8192, metadata["Width"])
	assert.Equal(t, 8192, metadata["Height"])

	head = append(swfHeader("FWS", 15), swfPackRect(31, 0, 8193*20, 0, 8192*20)...)
	assert.NotContains(t, SniffMetadata(head), "Width")
}

func TestDecodeHead(t *testing.T) {
	plain := append(swfHeader("FWS", 10), swfRect480x320...)

	var gz bytes.Buffer
	w := gzip.NewWriter(&gz)
	_, err := w.Write(plain)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	var br bytes.Buffer
	bw := brotli.NewWriter(&br)
	_, err = bw.Write(plain)
	require.NoError(t, err)
	require.NoError(t, bw.Close())

	assert.Equal(t, plain, decodeHead(plain, ""))
	assert.Equal(t, plain, decodeHead(gz.Bytes(), "gzip"))
	assert.Equal(t, plain, decodeHead(gz.Bytes(), " GZIP "))
	assert.Equal(t, plain, decodeHead(br.Bytes(), "br"))

	assert.Nil(t, decodeHead(plain, "deflate"))
	assert.Nil(t, decodeHead(plain, "gzip"))
	assert.Nil(t, decodeHead(nil, "gzip"))
	assert.Empty(t, decodeHead(nil, "br"))
	assert.Empty(t, decodeHead(plain, "br"))

	// truncated gzip stream still yields the leading bytes
	truncated := decodeHead(gz.Bytes()[:len(gz.Bytes())-6], "gzip")
	assert.True(t, bytes.HasPrefix(plain, truncated))
	assert.NotEmpty(t, truncated)

	// a large decoded stream is bounded to SniffBytes
	var big bytes.Buffer
	bw = brotli.NewWriter(&big)
	_, err = bw.Write(make([]byte, 1<<20))
	require.NoError(t, err)
	require.NoError(t, bw.Close())
	assert.Len(t, decodeHead(big.Bytes(), "br"), SniffBytes)
}
