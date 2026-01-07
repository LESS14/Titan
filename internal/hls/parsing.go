package hls

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"titan-engine/internal/core"

	"github.com/grafov/m3u8"
)

type SegmentJob struct {
	Index int
	SeqID uint64
	URL   string
	Key   *Key
}

type Key struct {
	Method string
	URI    string
	IV     []byte
	Key    []byte
}

func ParseM3U8(app *core.Titan, urlStr string) ([]SegmentJob, bool, error) {
	cleanUrl := strings.ReplaceAll(urlStr, "\\", "")
	cleanUrl = strings.Trim(cleanUrl, "\"'")

	content, err := fetchBytes(app, cleanUrl)
	if err != nil {
		return nil, false, err
	}
	playlist, _, err := m3u8.DecodeFrom(bytes.NewReader(content), true)
	if err != nil {
		return nil, false, fmt.Errorf("m3u8 decode error: %v", err)
	}

	baseUrl, _ := url.Parse(cleanUrl)

	switch p := playlist.(type) {
	case *m3u8.MasterPlaylist:
		var bestVariant *m3u8.Variant
		for _, v := range p.Variants {
			if bestVariant == nil || v.Bandwidth > bestVariant.Bandwidth {
				bestVariant = v
			}
		}
		if bestVariant == nil {
			return nil, false, fmt.Errorf("no variants in master")
		}
		varUrl, _ := baseUrl.Parse(bestVariant.URI)
		return ParseM3U8(app, varUrl.String())

	case *m3u8.MediaPlaylist:
		var segments []SegmentJob
		keyCache := make(map[string][]byte)

		for i, seg := range p.Segments {
			if seg == nil {
				continue
			}

			if seg.Key != nil {
				method := seg.Key.Method
				if method == "SAMPLE-AES" || method == "SAMPLE-AES-CTR" {
					return nil, true, nil
				}
				if method != "AES-128" && method != "NONE" {
					return nil, false, fmt.Errorf("unsupported encryption: %s", method)
				}
			}

			fullUrl, _ := baseUrl.Parse(seg.URI)
			var hlsKey *Key

			if seg.Key != nil && seg.Key.Method == "AES-128" {
				if seg.Key.URI == "" {
					continue
				}
				keyUrl, _ := baseUrl.Parse(seg.Key.URI)
				kStr := keyUrl.String()

				kBytes, exists := keyCache[kStr]
				if !exists {
					kb, err := fetchBytes(app, kStr)
					if err != nil {
						return nil, false, err
					}
					keyCache[kStr] = kb
					kBytes = kb
				}

				iv := []byte(nil)
				if seg.Key.IV != "" {
					ivStr := strings.TrimPrefix(seg.Key.IV, "0x")
					iv, _ = hex.DecodeString(ivStr)
				}
				hlsKey = &Key{Method: "AES-128", URI: kStr, Key: kBytes, IV: iv}
			}

			segments = append(segments, SegmentJob{
				Index: i, SeqID: p.SeqNo + uint64(i), URL: fullUrl.String(), Key: hlsKey,
			})
		}
		return segments, false, nil
	}
	return nil, false, fmt.Errorf("unknown playlist type")
}

func fetchBytes(app *core.Titan, urlStr string) ([]byte, error) {
	u, err := url.Parse(urlStr)
	if err != nil {
		return nil, err
	}

	if strings.HasPrefix(urlStr, "https://") {
		u.Opaque = "//" + urlStr[8:]
	} else if strings.HasPrefix(urlStr, "http://") {
		u.Opaque = "//" + urlStr[7:]
	}

	req, _ := http.NewRequestWithContext(app.Ctx, "GET", urlStr, nil)
	req.URL = u
	core.MimicHeaders(req)

	resp, err := app.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024))
	if err != nil {
		return nil, err
	}

	if string(data) == ":3" {
		return nil, fmt.Errorf("security block ':3' (Check Headers)")
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	return data, nil
}

func DecryptAES128(data, key, iv []byte, seqID uint64) ([]byte, error) {
	if len(data)%aes.BlockSize != 0 {
		return nil, fmt.Errorf("align error")
	}
	finalIV := iv
	if len(finalIV) == 0 {
		finalIV = make([]byte, 16)
		binary.BigEndian.PutUint64(finalIV[8:], seqID)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	mode := cipher.NewCBCDecrypter(block, finalIV)
	mode.CryptBlocks(data, data)

	paddingLen := int(data[len(data)-1])
	if paddingLen == 0 || paddingLen > aes.BlockSize {
		return nil, fmt.Errorf("padding error")
	}
	return data[:len(data)-paddingLen], nil
}
