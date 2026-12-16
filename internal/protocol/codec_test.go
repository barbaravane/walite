package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	payload := []byte("hello-walite")
	if err := WriteFrame(&buf, OpPingReq, payload); err != nil {
		t.Fatalf("WriteFrame failed: %v", err)
	}

	frame, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.OpCode != OpPingReq {
		t.Fatalf("expected opcode 0x%02x, got 0x%02x", OpPingReq, frame.OpCode)
	}
	if !bytes.Equal(frame.Payload, payload) {
		t.Fatalf("expected payload %q, got %q", payload, frame.Payload)
	}
}

func TestFrameEmptyPayload(t *testing.T) {
	raw := EncodeFrame(OpPingReq, nil)
	frame, err := ReadFrame(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("ReadFrame failed: %v", err)
	}
	if frame.OpCode != OpPingReq || frame.Payload != nil {
		t.Fatalf("unexpected frame: %+v", frame)
	}
}

func TestReadFrameErrors(t *testing.T) {
	t.Run("clean EOF", func(t *testing.T) {
		_, err := ReadFrame(bytes.NewReader(nil))
		if !errors.Is(err, io.EOF) {
			t.Fatalf("expected io.EOF, got %v", err)
		}
	})

	t.Run("truncated header", func(t *testing.T) {
		_, err := ReadFrame(bytes.NewReader([]byte{0, 0, 0, 4}))
		if !errors.Is(err, ErrTruncatedFrame) {
			t.Fatalf("expected ErrTruncatedFrame, got %v", err)
		}
	})

	t.Run("truncated payload", func(t *testing.T) {
		raw := EncodeFrame(OpPingReq, []byte("abcdef"))
		_, err := ReadFrame(bytes.NewReader(raw[:len(raw)-2]))
		if !errors.Is(err, ErrTruncatedFrame) {
			t.Fatalf("expected ErrTruncatedFrame, got %v", err)
		}
	})

	t.Run("invalid magic", func(t *testing.T) {
		raw := EncodeFrame(OpPingReq, nil)
		binary.BigEndian.PutUint16(raw[4:6], 0xDEAD)
		_, err := ReadFrame(bytes.NewReader(raw))
		if !errors.Is(err, ErrInvalidMagic) {
			t.Fatalf("expected ErrInvalidMagic, got %v", err)
		}
	})

	t.Run("unsupported version", func(t *testing.T) {
		raw := EncodeFrame(OpPingReq, nil)
		raw[6] = 0x99
		_, err := ReadFrame(bytes.NewReader(raw))
		if !errors.Is(err, ErrUnsupportedVersion) {
			t.Fatalf("expected ErrUnsupportedVersion, got %v", err)
		}
	})

	t.Run("frame len too small", func(t *testing.T) {
		raw := EncodeFrame(OpPingReq, nil)
		binary.BigEndian.PutUint32(raw[0:4], 3)
		_, err := ReadFrame(bytes.NewReader(raw))
		if !errors.Is(err, ErrInvalidFrameLen) {
			t.Fatalf("expected ErrInvalidFrameLen, got %v", err)
		}
	})

	t.Run("frame len too large", func(t *testing.T) {
		raw := EncodeFrame(OpPingReq, nil)
		binary.BigEndian.PutUint32(raw[0:4], MaxFrameBytes+1)
		_, err := ReadFrame(bytes.NewReader(raw))
		if !errors.Is(err, ErrFrameTooLarge) {
			t.Fatalf("expected ErrFrameTooLarge, got %v", err)
		}
	})
}
