// Package store implements embedded Pebble persistence with big-endian ordered keys,
// atomic dual-LSN watermarks, range-delete compaction, and crash recovery.
package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// Key prefixes matching §3.4.
const (
	prefixMeta    = "meta/"
	prefixBFChunk = "bf_chunk/"
	prefixQueue   = "q/"
	prefixTxTmp   = "tx_tmp/"
	prefixDLQ     = "dlq/"
)

// DBStateKey returns meta/{db}/state.
func DBStateKey(db string) []byte {
	return []byte(prefixMeta + db + "/state")
}

// DBStateScanPrefix returns the prefix covering all DB state keys by iterating meta/ and filtering suffix "/state".
func MetaPrefix() []byte {
	return []byte(prefixMeta)
}

// ChunkSeqKey returns meta/{db}/chunk_seq for persisted monotonic watermark chunk IDs.
func ChunkSeqKey(db string) []byte {
	return []byte(prefixMeta + db + "/chunk_seq")
}

// RelMetaDBPrefix returns meta/{db}/rel/.
func RelMetaDBPrefix(db string) []byte {
	return []byte(prefixMeta + db + "/rel/")
}

// RelMetaKey returns meta/{db}/rel/{oid_be32}/{ver_be32}.
func RelMetaKey(db string, oid, ver uint32) []byte {
	p := prefixMeta + db + "/rel/"
	buf := make([]byte, len(p)+4+1+4)
	copy(buf, p)
	binary.BigEndian.PutUint32(buf[len(p):], oid)
	buf[len(p)+4] = '/'
	binary.BigEndian.PutUint32(buf[len(p)+5:], ver)
	return buf
}

// RelMetaOIDPrefix returns meta/{db}/rel/{oid_be32}/.
func RelMetaOIDPrefix(db string, oid uint32) []byte {
	p := prefixMeta + db + "/rel/"
	buf := make([]byte, len(p)+4+1)
	copy(buf, p)
	binary.BigEndian.PutUint32(buf[len(p):], oid)
	buf[len(p)+4] = '/'
	return buf
}

// BackfillStateKey returns meta/{db}/backfill/{table}.
func BackfillStateKey(db, table string) []byte {
	return []byte(prefixMeta + db + "/backfill/" + table)
}

// BackfillStateDBPrefix returns meta/{db}/backfill/.
func BackfillStateDBPrefix(db string) []byte {
	return []byte(prefixMeta + db + "/backfill/")
}

// BFChunkPrefix returns bf_chunk/{db}/{table}/{chunk_id_be64}/.
func BFChunkPrefix(db, table string, chunkID uint64) []byte {
	p := prefixBFChunk + db + "/" + table + "/"
	buf := make([]byte, len(p)+8+1)
	copy(buf, p)
	binary.BigEndian.PutUint64(buf[len(p):], chunkID)
	buf[len(p)+8] = '/'
	return buf
}

// BFChunkTablePrefix returns bf_chunk/{db}/{table}/.
func BFChunkTablePrefix(db, table string) []byte {
	return []byte(prefixBFChunk + db + "/" + table + "/")
}

// BFChunkDBPrefix returns bf_chunk/{db}/.
func BFChunkDBPrefix(db string) []byte {
	return []byte(prefixBFChunk + db + "/")
}

// BFChunkKey returns bf_chunk/{db}/{table}/{chunk_id_be64}/{seq_be32}.
func BFChunkKey(db, table string, chunkID uint64, seq uint32) []byte {
	pfx := BFChunkPrefix(db, table, chunkID)
	buf := make([]byte, len(pfx)+4)
	copy(buf, pfx)
	binary.BigEndian.PutUint32(buf[len(pfx):], seq)
	return buf
}

// QueueDBPrefix returns q/{db}/.
func QueueDBPrefix(db string) []byte {
	return []byte(prefixQueue + db + "/")
}

// QueueLSNPrefix returns q/{db}/{commit_lsn_be64}/.
func QueueLSNPrefix(db string, commitLSN uint64) []byte {
	pfx := QueueDBPrefix(db)
	buf := make([]byte, len(pfx)+8+1)
	copy(buf, pfx)
	binary.BigEndian.PutUint64(buf[len(pfx):], commitLSN)
	buf[len(pfx)+8] = '/'
	return buf
}

// QueueKey returns q/{db}/{commit_lsn_be64}/{seq_be32}.
func QueueKey(db string, commitLSN uint64, seq uint32) []byte {
	pfx := QueueDBPrefix(db)
	buf := make([]byte, len(pfx)+8+1+4)
	copy(buf, pfx)
	binary.BigEndian.PutUint64(buf[len(pfx):], commitLSN)
	buf[len(pfx)+8] = '/'
	binary.BigEndian.PutUint32(buf[len(pfx)+9:], seq)
	return buf
}

// ParseQueueKey extracts commitLSN and seq from q/{db}/{commit_lsn_be64}/{seq_be32}.
func ParseQueueKey(db string, key []byte) (commitLSN uint64, seq uint32, err error) {
	pfx := QueueDBPrefix(db)
	if len(key) != len(pfx)+13 || !bytes.HasPrefix(key, pfx) || key[len(pfx)+8] != '/' {
		return 0, 0, fmt.Errorf("invalid queue key length/prefix for db %q", db)
	}
	commitLSN = binary.BigEndian.Uint64(key[len(pfx) : len(pfx)+8])
	seq = binary.BigEndian.Uint32(key[len(pfx)+9 : len(pfx)+13])
	return commitLSN, seq, nil
}

// TxTmpDBPrefix returns tx_tmp/{db}/.
func TxTmpDBPrefix(db string) []byte {
	return []byte(prefixTxTmp + db + "/")
}

// TxTmpXIDPrefix returns tx_tmp/{db}/{xid_be32}/.
func TxTmpXIDPrefix(db string, xid uint32) []byte {
	pfx := TxTmpDBPrefix(db)
	buf := make([]byte, len(pfx)+4+1)
	copy(buf, pfx)
	binary.BigEndian.PutUint32(buf[len(pfx):], xid)
	buf[len(pfx)+4] = '/'
	return buf
}

// TxTmpKey returns tx_tmp/{db}/{xid_be32}/{seq_be32}.
func TxTmpKey(db string, xid, seq uint32) []byte {
	pfx := TxTmpXIDPrefix(db, xid)
	buf := make([]byte, len(pfx)+4)
	copy(buf, pfx)
	binary.BigEndian.PutUint32(buf[len(pfx):], seq)
	return buf
}

// DLQDBPrefix returns dlq/{db}/.
func DLQDBPrefix(db string) []byte {
	return []byte(prefixDLQ + db + "/")
}

// DLQKey returns dlq/{db}/{ts_be64}/{seq_be32}.
func DLQKey(db string, tsNano uint64, seq uint32) []byte {
	pfx := DLQDBPrefix(db)
	buf := make([]byte, len(pfx)+8+1+4)
	copy(buf, pfx)
	binary.BigEndian.PutUint64(buf[len(pfx):], tsNano)
	buf[len(pfx)+8] = '/'
	binary.BigEndian.PutUint32(buf[len(pfx)+9:], seq)
	return buf
}

// NextKey returns the immediate lexicographic successor of k for inclusive DeleteRange end bounds.
func NextKey(k []byte) []byte {
	out := make([]byte, len(k)+1)
	copy(out, k)
	out[len(k)] = 0x00
	return out
}

// PrefixUpperBound returns the exclusive upper bound key covering all keys with the given prefix.
func PrefixUpperBound(prefix []byte) []byte {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0xff {
			out := make([]byte, i+1)
			copy(out, prefix[:i+1])
			out[i]++
			return out
		}
	}
	return nil
}
