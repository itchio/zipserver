package zipserver

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"io"
	"strings"

	"github.com/andybalholm/brotli"
)

// SniffBytes is the number of leading bytes of a copied file that are kept
// for metadata detection.
const SniffBytes = 1024

// A SWF RECT is at most 5 + 4*31 bits.
const swfRectMaxBytes = 17

const swfTwipsPerPixel = 20

// Flash caps the stage at 8192x8192, anything larger is a malformed RECT
const swfMaxDimension = 8192

// SniffMetadata inspects the leading bytes of a file and returns what it can
// tell about it, or nil when the format isn't recognized. Malformed input is
// never an error, it just yields fewer fields.
func SniffMetadata(head []byte) map[string]any {
	if m := sniffSWF(head); m != nil {
		return m
	}
	return nil
}

// decodeHead returns up to SniffBytes of the file's own bytes when the stored
// object has a Content-Encoding, so sniffing sees the same data a browser
// would. Returns nil for an unsupported encoding or a stream that can't be
// opened; a truncated stream yields the bytes before the cut.
func decodeHead(head []byte, contentEncoding string) []byte {
	var decoder io.Reader
	switch strings.ToLower(strings.TrimSpace(contentEncoding)) {
	case "":
		return head
	case "gzip":
		reader, err := gzip.NewReader(bytes.NewReader(head))
		if err != nil {
			return nil
		}
		defer reader.Close()
		decoder = reader
	case "br":
		decoder = brotli.NewReader(bytes.NewReader(head))
	default:
		return nil
	}

	buf := make([]byte, SniffBytes)
	// Keep partial output: a truncated stream can still contain useful metadata.
	n, _ := io.ReadFull(decoder, buf)
	return buf[:n]
}

func sniffSWF(head []byte) map[string]any {
	// signature, version, and file length
	if len(head) < 8 {
		return nil
	}

	signature := string(head[:3])
	version := int(head[3])
	body := head[8:]

	var rect []byte
	compression := ""

	switch signature {
	case "FWS":
		rect = body
	case "CWS":
		compression = "zlib"
		if reader, err := zlib.NewReader(bytes.NewReader(body)); err == nil {
			defer reader.Close()
			buf := make([]byte, swfRectMaxBytes)
			// a truncated stream still yields the bytes before the cut
			n, _ := io.ReadFull(reader, buf)
			rect = buf[:n]
		}
	case "ZWS":
		compression = "lzma"
	default:
		return nil
	}

	metadata := map[string]any{
		"Format":  "swf",
		"Version": version,
	}

	if compression != "" {
		metadata["Compression"] = compression
	}

	if width, height, ok := parseSWFRect(rect); ok {
		metadata["Width"] = width
		metadata["Height"] = height
	}

	return metadata
}

// parseSWFRect reads the stage RECT at the start of the uncompressed SWF
// body and returns its size in pixels.
func parseSWFRect(b []byte) (width, height int, ok bool) {
	readBits := func(pos, count uint) (uint64, bool) {
		var value uint64
		for i := uint(0); i < count; i++ {
			p := pos + i
			if p/8 >= uint(len(b)) {
				return 0, false
			}
			bit := (b[p/8] >> (7 - p%8)) & 1
			value = value<<1 | uint64(bit)
		}
		return value, true
	}

	nbits, ok := readBits(0, 5)
	if !ok || nbits == 0 {
		return 0, 0, false
	}

	var fields [4]int64
	pos := uint(5)
	for i := range fields {
		value, ok := readBits(pos, uint(nbits))
		if !ok {
			return 0, 0, false
		}
		if (value>>(nbits-1))&1 == 1 {
			fields[i] = int64(value) - (int64(1) << nbits)
		} else {
			fields[i] = int64(value)
		}
		pos += uint(nbits)
	}

	xmin, xmax, ymin, ymax := fields[0], fields[1], fields[2], fields[3]
	twipsWidth := xmax - xmin
	twipsHeight := ymax - ymin
	if twipsWidth <= 0 || twipsHeight <= 0 {
		return 0, 0, false
	}

	width = int((twipsWidth + swfTwipsPerPixel/2) / swfTwipsPerPixel)
	height = int((twipsHeight + swfTwipsPerPixel/2) / swfTwipsPerPixel)
	if width <= 0 || height <= 0 || width > swfMaxDimension || height > swfMaxDimension {
		return 0, 0, false
	}

	return width, height, true
}
