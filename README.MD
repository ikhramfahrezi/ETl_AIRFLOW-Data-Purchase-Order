🚀 ETL Airflow: Load & Transform Data CSV ke PostgreSQL
Sistem otomasi ETL (Extract, Transform, Load) menggunakan Apache Airflow untuk membaca file CSV, memfilter data berdasarkan nilai nominal, lalu memuat hasilnya ke database PostgreSQL. Proyek ini dibangun dalam lingkungan Docker dan dirancang untuk dijalankan secara mandiri — cocok sebagai portofolio teknis data engineer.

Fitur Utama:
Extract: Membaca file rekap_300_PO_variatif_final.csv dari direktori lokal
Transform:
Normalisasi nama kolom ke lowercase
Konversi kolom nominal ke tipe numerik
Filter hanya baris dengan nominal > 10.000.000
Load: Memasukkan data hasil transformasi ke tabel PostgreSQL purchase_order
Orkestrasi: Semua proses dijalankan oleh DAG Airflow tanpa intervensi manual
Aman & Scalable: Menggunakan Airflow Connection, XCom, dan Docker

Struktur Proyek:
etl_airflow/
├── docker-compose.yml          # Konfigurasi layanan Airflow + PostgreSQL + Redis
├── dags/
│   └── dags_with_postgres.py   # DAG ETL utama (Python)
├── raw_data/
│   └── rekap_300_PO_variatif_final.csv  # File input data (sumber CSV)
└── README.md                   # Dokumentasi proyek ini

Prasyarat
Pastikan kamu memiliki: 
- Docker > 20.10
- Docker-Compose > 2.20

🚀 Langkah-Langkah Jalankan
1. Clone Atau unduh proyek
git clone https://github.com/USERNAME/etl_airflow.git
cd etl_airflow

2. Siapkan File Data
pastikan file csv ada di folder raw_data:
ls -la raw_data/rekap_300_PO_variatif_final.csv 
Jika belum ada, salin filemu ke folder tersebut:
cp /path/to/your/rekap_300_PO_variatif_final.csv raw_data/

3. Jalankan Layanan dengan Docker
docker-compose up -d
Tunggu 1–2 menit hingga semua container sehat. Cek status:
docker ps
Pastikan container berikut berstatus Up dan Healthy:

etl_airflow-airflow-webserver-1
etl_airflow-postgres-1
etl_airflow-airflow-scheduler-1

4. Akses ui Airflow
buka browse dan kunjungi
👉 http://localhost:8081

Login dengan:

Username: airflow
Password: airflow

5. Buat Airflow Connection ke Postgresql
Di UI Airflow → Admin → Connections → +

Isi formulir berikut:
Conn Id: postgres_localhost
Conn Type: PostgreSQL
Host: host.docker.internal (untuk Windows/Mac) atau postgres (untuk Linux)
Port: 5432
Login: postgres
Password: postgres
Schema: test

6. Aktifkan DAG
Di halaman DAGs, cari dag_with_postgres
Klik tombol toggle di samping kanan agar status menjadi ON

7. Jalankan DAG Manual
Klik nama DAG dag_with_postgres → klik tombol ▶️ Run

Tunggu beberapa detik hingga semua task berwarna hijau (extract_data, transform_data, load_data).

8. Verifikasi Hasil di Database
Cek jumlah data yang berhasil dimuat:
docker exec -it etl_airflow-airflow-postgres-1 psql -U postgres -d airflow -c "SELECT COUNT(*) FROM purchase_order;"

