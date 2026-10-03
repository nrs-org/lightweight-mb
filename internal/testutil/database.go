package testutil

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/nrs-org/lightweight-mb/internal/catalog"
)

func Database(t testing.TB, seed bool) *sql.DB {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mirror.db")
	db, e := sql.Open("sqlite3", path+"?_txlock=immediate")
	if e != nil {
		t.Fatal(e)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	if e = catalog.Create(context.Background(), db); e != nil {
		t.Fatal(e)
	}
	if _, e = db.Exec("INSERT INTO mirror_state VALUES(1,1,31,100,'before',1)"); e != nil {
		t.Fatal(e)
	}
	if seed {
		if _, e = db.Exec(Seed); e != nil {
			t.Fatal(e)
		}
	}
	if e = catalog.CreateIndexes(context.Background(), db); e != nil {
		t.Fatal(e)
	}
	return db
}

// IDs are deliberately distinct from MBIDs. Shared/repeated credits exercise
// browse de-duplication; release media exercise single-track duration fallback.
const Seed = `
INSERT INTO artist VALUES(1,X'00000000000040008000000000000001','Artist A',''),(2,X'00000000000040008000000000000002','Artist B','');
INSERT INTO artist_alias VALUES(1,1,'エイ',1);
INSERT INTO artist_credit_name VALUES(100,0,1,'Artist A',' feat. '),(100,1,2,'Artist B',''),(100,2,1,'A',''),(101,0,2,'Artist B','');
INSERT INTO recording VALUES(10,X'00000000000040008000000000000010','Original',100,120000,'',0),(11,X'00000000000040008000000000000011','Cover',100,100000,'live',1);
INSERT INTO release VALUES(20,X'00000000000040008000000000000020','First',100,30,1,''),(21,X'00000000000040008000000000000021','Earlier',100,30,1,'');
INSERT INTO release_group VALUES(30,X'00000000000040008000000000000030','Group',100,1,'');
INSERT INTO release_group_primary_type VALUES(1,'Album',0);
INSERT INTO release_group_secondary_type VALUES(1,'Live',0);
INSERT INTO release_group_secondary_type_join VALUES(30,1);
INSERT INTO release_status VALUES(1,'Official');
INSERT INTO medium VALUES(40,20,1,1),(41,21,1,2);
INSERT INTO track VALUES(70,40,1,'Release title',101,10,110000,0),(71,41,1,'Original',100,10,130000,0),(72,41,2,'Cover',100,11,100000,0);
INSERT INTO iso_3166_1 VALUES('JP',1);
INSERT INTO release_country VALUES(20,1,2020,1,2),(21,1,2019,NULL,NULL);
INSERT INTO url VALUES(50,X'00000000000040008000000000000050','https://www.youtube.com/watch?v=test');
INSERT INTO isrc VALUES(1,10,'JPB602202407'),(2,11,'JPB602202407');
INSERT INTO work VALUES(60,X'00000000000040008000000000000060','Work'),(61,X'00000000000040008000000000000061','Arrangement');
INSERT INTO link_type VALUES(20,'performance'),(21,'arrangement'),(22,'remix'),(23,'vocal'),(24,'streaming');
INSERT INTO link VALUES(1,20),(2,20),(3,21),(4,22),(5,23),(6,24);
INSERT INTO link_attribute_type VALUES(7,'cover');
INSERT INTO link_attribute VALUES(2,7);
INSERT INTO l_recording_work VALUES(1,1,10,60),(2,2,11,61);
INSERT INTO l_work_work VALUES(1,3,60,61);
INSERT INTO l_recording_recording VALUES(1,4,11,10);
INSERT INTO l_artist_recording VALUES(1,5,1,10);
INSERT INTO l_artist_url VALUES(1,6,1,50);
INSERT INTO l_recording_url VALUES(1,6,10,50);
INSERT INTO l_release_url VALUES(1,6,20,50);
INSERT INTO l_release_group_url VALUES(1,6,30,50);
INSERT INTO recording_gid_redirect VALUES(X'00000000000040008000000000000099',10);
`
