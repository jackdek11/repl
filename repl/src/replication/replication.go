package replication

import (
	"context"
	"log"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	OutputPluginPGOutput = "pgoutput"
	OutputPluginWal2JSON = "wal2json"
)

func DropAndCreatePublication(conn *pgconn.PgConn) error {
	if err := conn.Exec(context.Background(), "DROP PUBLICATION IF EXISTS pglogrepl_demo;").Close(); err != nil {
		return err
	}
	if err := conn.Exec(context.Background(), "CREATE PUBLICATION pglogrepl_demo FOR ALL TABLES;").Close(); err != nil {
		return err
	}
	log.Println("Create publication pglogrepl_demo")
	return nil
}

func GetPluginArguments(outputPlugin string) []string {
	switch outputPlugin {
	case OutputPluginPGOutput:
		return []string{"proto_version '1'", "publication_names 'pglogrepl_demo'"}
	case OutputPluginWal2JSON:
		return []string{"\"pretty-print\" 'true'"}
	default:
		log.Fatalf("unknown output plugin: %s", outputPlugin)
	}
	return nil
}

func CreateReplicationSlot(conn *pgconn.PgConn, slotName, outputPlugin string) error {
	options := pglogrepl.CreateReplicationSlotOptions{Temporary: true}
	_, err := pglogrepl.CreateReplicationSlot(context.Background(), conn, slotName, outputPlugin, options)
	return err
}

func StartReplication(conn *pgconn.PgConn, slotName string, xLogPos pglogrepl.LSN, pluginArguments []string) error {
	options := pglogrepl.StartReplicationOptions{PluginArgs: pluginArguments}
	return pglogrepl.StartReplication(context.Background(), conn, slotName, xLogPos, options)
}

func SendStandbyStatusUpdate(conn *pgconn.PgConn, xLogPos pglogrepl.LSN) error {
	statusUpdate := pglogrepl.StandbyStatusUpdate{WALWritePosition: xLogPos}
	return pglogrepl.SendStandbyStatusUpdate(context.Background(), conn, statusUpdate)
}
