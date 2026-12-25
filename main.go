// Contoh aplikasi Go dengan worker untuk Rils Dev: satu program menjalankan
// halaman web dan worker antrean. Antrean disimpan di Postgres, jadi tugas tidak
// hilang saat versi baru dipasang. Tanpa DATABASE_URL, worker hanya berdetak.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	_ "github.com/lib/pq"
)

const versi = "1"

const (
	jumlahWorker = 3
	lamaTugas    = 500 * time.Millisecond
	batasAntrean = 500 // alamatnya terbuka untuk umum
)

const skema = `CREATE TABLE IF NOT EXISTS tugas (
	id bigserial PRIMARY KEY,
	dibuat timestamptz NOT NULL DEFAULT now(),
	selesai timestamptz,
	dikerjakan int NOT NULL DEFAULT 0,
	versi text)`

type aplikasi struct {
	db    *sql.DB
	mulai time.Time
	detak atomic.Int64
	hasil atomic.Int64
	galat atomic.Int64
}

// satuTugas mengambil satu tugas. Baris dikunci selama dikerjakan (SKIP LOCKED),
// jadi dua worker tidak mengambil tugas yang sama. Bila program mati di tengah,
// transaksinya batal dan tugas itu diambil lagi oleh worker berikutnya.
func (a *aplikasi) satuTugas(ctx context.Context) (bool, error) {
	tx, err := a.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var id int64
	err = tx.QueryRowContext(ctx, `SELECT id FROM tugas WHERE selesai IS NULL ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	select { // pekerjaan sungguhan ditaruh di sini
	case <-ctx.Done():
		return false, ctx.Err()
	case <-time.After(lamaTugas):
	}
	if _, err = tx.ExecContext(ctx, `UPDATE tugas SET selesai=now(), dikerjakan=dikerjakan+1, versi=$2 WHERE id=$1`, id, versi); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

func (a *aplikasi) worker(ctx context.Context) {
	for ctx.Err() == nil {
		ada, err := a.satuTugas(ctx)
		if err != nil && ctx.Err() == nil {
			a.galat.Add(1)
			log.Printf("worker: %v", err)
		}
		if ada {
			a.hasil.Add(1)
			continue
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
}

func (a *aplikasi) status(w http.ResponseWriter, r *http.Request) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	out := map[string]any{"versi": versi, "go": runtime.Version(), "hidup_detik": int(time.Since(a.mulai).Seconds()),
		"detak": a.detak.Load(), "selesai_di_proses_ini": a.hasil.Load(), "galat": a.galat.Load(),
		"memori_mb": m.Sys / 1024 / 1024, "postgres": a.db != nil}
	if a.db != nil {
		var antre, selesai, ganda int
		if err := a.db.QueryRowContext(r.Context(), `SELECT count(*) FILTER (WHERE selesai IS NULL), count(selesai), count(*) FILTER (WHERE dikerjakan>1) FROM tugas`).Scan(&antre, &selesai, &ganda); err != nil {
			out["postgres"] = "tidak terbaca"
		} else {
			out["antre"], out["selesai"], out["dikerjakan_ganda"] = antre, selesai, ganda
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (a *aplikasi) tambah(w http.ResponseWriter, r *http.Request) {
	if a.db == nil {
		http.Error(w, "Postgres belum dipasang", http.StatusConflict)
		return
	}
	n, err := strconv.Atoi(r.URL.Query().Get("n"))
	if err != nil || n < 1 || n > 100 {
		http.Error(w, "n harus 1 sampai 100", http.StatusBadRequest)
		return
	}
	res, err := a.db.ExecContext(r.Context(), `INSERT INTO tugas(dibuat) SELECT now() FROM generate_series(1,$1) WHERE (SELECT count(*) FROM tugas) + $1 <= $2`, n, batasAntrean)
	if err != nil {
		log.Printf("tambah: %v", err)
		http.Error(w, "gagal menambah tugas", http.StatusInternalServerError)
		return
	}
	k, _ := res.RowsAffected()
	if k == 0 {
		http.Error(w, "antrean contoh sudah penuh", http.StatusTooManyRequests)
		return
	}
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(strconv.FormatInt(k, 10) + " tugas masuk\n"))
}

func buka(ctx context.Context, url string) (*sql.DB, error) {
	db, err := sql.Open("postgres", url)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(jumlahWorker + 2)
	for i := 0; i < 30; i++ { // Postgres bisa menyala belakangan
		if _, err = db.ExecContext(ctx, skema); err == nil {
			return db, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return nil, err
}

func main() {
	ctx, henti := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer henti()
	a := &aplikasi{mulai: time.Now()}
	if url := os.Getenv("DATABASE_URL"); url != "" {
		db, err := buka(ctx, url)
		if err != nil {
			log.Fatal("Postgres tidak bisa dipakai: ", err)
		}
		a.db = db
	}
	selesai := make(chan struct{}, jumlahWorker+1)
	go func() {
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for ctx.Err() == nil {
			select {
			case <-ctx.Done():
			case <-t.C:
				a.detak.Add(1)
			}
		}
		selesai <- struct{}{}
	}()
	jalan := 1
	if a.db != nil {
		for range jumlahWorker {
			jalan++
			go func() { a.worker(ctx); selesai <- struct{}{} }()
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /status", a.status)
	mux.HandleFunc("POST /tugas", a.tambah)
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	srv := &http.Server{Addr: "0.0.0.0:" + port, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	log.Printf("versi %s menyala di port %s, worker %d, postgres %v", versi, port, jumlahWorker, a.db != nil)
	<-ctx.Done()
	log.Print("diminta berhenti: tugas yang belum selesai kembali ke antrean")
	c, batal := context.WithTimeout(context.Background(), 8*time.Second)
	defer batal()
	_ = srv.Shutdown(c)
	for range jalan {
		<-selesai
	}
	log.Print("berhenti dengan rapi")
}
