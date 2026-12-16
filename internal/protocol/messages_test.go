package protocol

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/barbaravane/walite/internal/log"
)

func TestMessageRoundTrips(t *testing.T) {
	t.Run("produce req/resp", func(t *testing.T) {
		req := ProduceReq{
			Topic:       "events",
			PartitionID: 2,
			Records: []*log.Record{
				{Timestamp: 12345, Key: []byte("k1"), Value: []byte("v1")},
			},
		}
		decReq, err := DecodeProduceReq(EncodeProduceReq(req))
		if err != nil {
			t.Fatalf("DecodeProduceReq failed: %v", err)
		}
		if decReq.Topic != req.Topic || decReq.PartitionID != req.PartitionID || len(decReq.Records) != 1 {
			t.Fatalf("unexpected ProduceReq: %+v", decReq)
		}
		if !bytes.Equal(decReq.Records[0].Key, []byte("k1")) || !bytes.Equal(decReq.Records[0].Value, []byte("v1")) {
			t.Fatalf("unexpected record: %+v", decReq.Records[0])
		}

		resp := ProduceResp{Status: StatusOK, BaseOffset: 42, Count: 1}
		decResp, err := DecodeProduceResp(EncodeProduceResp(resp))
		if err != nil {
			t.Fatalf("DecodeProduceResp failed: %v", err)
		}
		if decResp != resp {
			t.Fatalf("expected %+v, got %+v", resp, decResp)
		}
	})

	t.Run("consume req/resp", func(t *testing.T) {
		req := ConsumeReq{Topic: "events", PartitionID: 1, Offset: 10, MaxBytes: 4096}
		decReq, err := DecodeConsumeReq(EncodeConsumeReq(req))
		if err != nil {
			t.Fatalf("DecodeConsumeReq failed: %v", err)
		}
		if decReq != req {
			t.Fatalf("expected %+v, got %+v", req, decReq)
		}

		resp := ConsumeResp{
			Status: StatusOK,
			Records: []*log.Record{
				{Offset: 10, Timestamp: 99, Key: []byte("k"), Value: []byte("v")},
			},
		}
		decResp, err := DecodeConsumeResp(EncodeConsumeResp(resp))
		if err != nil {
			t.Fatalf("DecodeConsumeResp failed: %v", err)
		}
		if decResp.Status != StatusOK || len(decResp.Records) != 1 || decResp.Records[0].Offset != 10 {
			t.Fatalf("unexpected ConsumeResp: %+v", decResp)
		}
	})

	t.Run("offset and commit", func(t *testing.T) {
		offReq := OffsetReq{GroupID: "g1", Topic: "t1", PartitionID: 3}
		decOffReq, err := DecodeOffsetReq(EncodeOffsetReq(offReq))
		if err != nil {
			t.Fatalf("DecodeOffsetReq failed: %v", err)
		}
		if decOffReq != offReq {
			t.Fatalf("expected %+v, got %+v", offReq, decOffReq)
		}

		offResp := OffsetResp{Status: StatusErrOffsetNotFound, Offset: 0}
		decOffResp, err := DecodeOffsetResp(EncodeOffsetResp(offResp))
		if err != nil {
			t.Fatalf("DecodeOffsetResp failed: %v", err)
		}
		if decOffResp != offResp {
			t.Fatalf("expected %+v, got %+v", offResp, decOffResp)
		}

		comReq := CommitReq{GroupID: "g1", Topic: "t1", PartitionID: 3, Offset: 77, Metadata: "m"}
		decComReq, err := DecodeCommitReq(EncodeCommitReq(comReq))
		if err != nil {
			t.Fatalf("DecodeCommitReq failed: %v", err)
		}
		if decComReq != comReq {
			t.Fatalf("expected %+v, got %+v", comReq, decComReq)
		}

		comResp := CommitResp{Status: StatusOK}
		decComResp, err := DecodeCommitResp(EncodeCommitResp(comResp))
		if err != nil {
			t.Fatalf("DecodeCommitResp failed: %v", err)
		}
		if decComResp != comResp {
			t.Fatalf("expected %+v, got %+v", comResp, decComResp)
		}
	})

	t.Run("ping/pong", func(t *testing.T) {
		ping := PingReq{Echo: []byte("ping")}
		decPing, err := DecodePingReq(EncodePingReq(ping))
		if err != nil {
			t.Fatalf("DecodePingReq failed: %v", err)
		}
		if !bytes.Equal(decPing.Echo, ping.Echo) {
			t.Fatalf("expected %q, got %q", ping.Echo, decPing.Echo)
		}

		pong := PongResp{Echo: []byte("pong")}
		decPong, err := DecodePongResp(EncodePongResp(pong))
		if err != nil {
			t.Fatalf("DecodePongResp failed: %v", err)
		}
		if !bytes.Equal(decPong.Echo, pong.Echo) {
			t.Fatalf("expected %q, got %q", pong.Echo, decPong.Echo)
		}
	})

	t.Run("list topics/partitions", func(t *testing.T) {
		ltReq, err := DecodeListTopicsReq(EncodeListTopicsReq(ListTopicsReq{}))
		if err != nil || ltReq != (ListTopicsReq{}) {
			t.Fatalf("DecodeListTopicsReq failed: %v", err)
		}

		ltResp := ListTopicsResp{Status: StatusOK, Topics: []string{"alpha", "beta"}}
		decLTResp, err := DecodeListTopicsResp(EncodeListTopicsResp(ltResp))
		if err != nil {
			t.Fatalf("DecodeListTopicsResp failed: %v", err)
		}
		if decLTResp.Status != StatusOK || len(decLTResp.Topics) != 2 || decLTResp.Topics[0] != "alpha" || decLTResp.Topics[1] != "beta" {
			t.Fatalf("unexpected ListTopicsResp: %+v", decLTResp)
		}

		lpReq := ListPartitionsReq{Topic: "alpha"}
		decLPReq, err := DecodeListPartitionsReq(EncodeListPartitionsReq(lpReq))
		if err != nil || decLPReq != lpReq {
			t.Fatalf("DecodeListPartitionsReq failed: %v (%+v)", err, decLPReq)
		}

		lpResp := ListPartitionsResp{Status: StatusOK, Partitions: []uint32{0, 2, 5}}
		decLPResp, err := DecodeListPartitionsResp(EncodeListPartitionsResp(lpResp))
		if err != nil {
			t.Fatalf("DecodeListPartitionsResp failed: %v", err)
		}
		if decLPResp.Status != StatusOK || len(decLPResp.Partitions) != 3 || decLPResp.Partitions[1] != 2 {
			t.Fatalf("unexpected ListPartitionsResp: %+v", decLPResp)
		}

		pbReq := PartitionBoundsReq{Topic: "alpha", PartitionID: 2}
		decPBReq, err := DecodePartitionBoundsReq(EncodePartitionBoundsReq(pbReq))
		if err != nil || decPBReq != pbReq {
			t.Fatalf("DecodePartitionBoundsReq failed: %v (%+v)", err, decPBReq)
		}

		pbResp := PartitionBoundsResp{Status: StatusOK, OldestOffset: 10, NextOffset: 25}
		decPBResp, err := DecodePartitionBoundsResp(EncodePartitionBoundsResp(pbResp))
		if err != nil || decPBResp != pbResp {
			t.Fatalf("DecodePartitionBoundsResp failed: %v (%+v)", err, decPBResp)
		}
	})
}

func TestStringClampingAndMalformedPayloads(t *testing.T) {
	oversized := strings.Repeat("a", maxStringBytes+50)
	decReq, err := DecodeProduceReq(EncodeProduceReq(ProduceReq{Topic: oversized, PartitionID: 0}))
	if err != nil {
		t.Fatalf("DecodeProduceReq oversized topic failed: %v", err)
	}
	if len(decReq.Topic) != maxStringBytes {
		t.Fatalf("expected topic clamped to %d, got %d", maxStringBytes, len(decReq.Topic))
	}

	if _, err := DecodeProduceReq([]byte{0x00}); !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("expected ErrMalformedPayload for truncated ProduceReq, got %v", err)
	}
	if _, err := DecodeConsumeResp([]byte{0x00}); !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("expected ErrMalformedPayload for truncated ConsumeResp, got %v", err)
	}
	if _, err := DecodeCommitReq([]byte{0x00}); !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("expected ErrMalformedPayload for truncated CommitReq, got %v", err)
	}
}
