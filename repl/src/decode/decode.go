package decode

import "github.com/jackc/pgx/v5/pgtype"

// DecodeTextColumnData decodes the text column data based on the provided data type.
func DecodeTextColumnData(data []byte, dataType uint32) (interface{}, error) {
	mi := pgtype.NewMap()
	if dt, ok := mi.TypeForOID(dataType); ok {
		return dt.Codec.DecodeValue(mi, dataType, pgtype.TextFormatCode, data)
	}
	return string(data), nil
}