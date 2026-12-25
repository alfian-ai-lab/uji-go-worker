# uji-go-worker

Contoh aplikasi Go untuk Rils Dev: satu program menjalankan halaman web dan worker antrean di Postgres.

- `GET /` menjawab `ok`
- `GET /status` keadaan worker dan antrean
- `POST /tugas?n=10` menambah tugas

Port dibaca dari `PORT`, Postgres dari `DATABASE_URL`.
