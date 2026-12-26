# Polyester Testnet Bot

Bot trading otomatis untuk **Polyester Testnet** (`testnet.polyester.com`),
jalan tiap hari lewat GitHub Actions. Testnet saja — dana paper, tidak ada
uang asli, dan environment testnet dikunci di kode (tidak ada switch mainnet).

## Strategi terjadwal (mode `maker`, sejak 27 Des 2026)

Jadwal 07.35 WIB menjalankan mode `maker`: claim daily reward, convert hanya
reward yang ter-credit dari claim run itu (holding lama tidak ikut terjual),
lalu siklus post-only maker (improve best bid/ask 1 tick, tunggu fill 45
detik per leg, cancel sisa, market-sell remainder) sampai volume terisi hari
itu mencapai 500k USD. Pengaman: volume hari itu dibaca ulang dari order
history sebelum trading (run no-op kalau target sudah tercapai, jadi schedule
yang muncul telat tidak mendobelkan volume), berhenti kalau drag terukur/
terproyeksi melewati $300 atau equity di bawah 50% saldo awal run, budget
240 menit. Mode lama (`volume` market, `run`, `maker-test`, dll) tetap bisa
dipilih manual lewat workflow_dispatch.

| Item | Nilai |
|---|---|
| Jadwal | Tiap hari **07.35 WIB** (00.35 UTC, setelah reset claim 00.00 UTC) |
| Faucet | Claim daily reward otomatis (sekali per hari UTC) |
| Pair (5) | BTC-USDT, ETH-USDT, SOL-USDT, BNB-USDT, XRP-USDT |
| Buy | Market buy **$50** per pair per ronde |
| Jarak buy | **5 menit** antar ronde |
| Sell | Setelah buy satu pair terisi **≥ $500**, semua hasil buy pair itu di-market-sell |

Jadi per pair: 10× buy $50 = $500, lalu sell. Total volume harian kira-kira
$2.500 buy + $2.500 sell.

Pair dijalankan paralel sejauh saldo USDT memungkinkan (satu pair butuh ±$500
tertahan sampai sell). Kalau saldo kecil, pair diselesaikan satu-satu dan
hasil sell dipakai lagi untuk pair berikutnya — semua 5 pair tetap selesai,
hanya lebih lama (maksimal ±3 jam 45 menit). Kalau saldo bahkan di bawah
$500, bot menjual dulu akumulasi sementara untuk memutar modal, lalu lanjut
buy pair yang sama sampai total buy terisi $500.

Bot aman di-run ulang di hari yang sama: setiap order punya
`client_order_id` tetap per hari, dan progres dibaca ulang dari order
history, jadi tidak ada buy/sell dobel.

## Setup (sekali saja)

1. Buat akun di [testnet.polyester.com](https://testnet.polyester.com), lalu
   claim daily reward manual pertama kali (perlu verifikasi Discord/X sekali).
2. Buat **API key** untuk **Main Account** (bukan subaccount — daily claim
   hanya bisa dari main account):
   - Menu **API Keys** → key baru → **Generate in browser**.
   - Izin: **Spot Trading** (order placement untuk 5 pair di atas, max order
     size minimal $50), **Balances**, **Read daily claims**, dan
     **Claim daily reward**.
   - Simpan **Key ID** (`ak_...`) dan **private key** (64 karakter hex,
     hanya ditampilkan sekali).
3. Di repo GitHub ini: **Settings → Secrets and variables → Actions**,
   tambahkan secret berikut (jangan pernah commit nilainya ke repo/chat):
   - `POLYESTER_API_KEY_ID`
   - `POLYESTER_API_PRIVATE_KEY`
   - `POLYESTER_ACCOUNT_ID` (opsional, dari Profile → Account ID)
4. Uji dulu: tab **Actions → Polyester Testnet Bot → Run workflow**,
   mode `check` (read-only, tanpa order). Kalau log-nya OK, jadwal harian
   07.35 WIB akan jalan sendiri. Mode `run` + centang *Dry run* untuk
   simulasi tanpa claim/order.

## Konfigurasi (env, opsional)

| Env | Default | Arti |
|---|---|---|
| `BOT_PAIRS` | 5 pair di atas | Daftar pair, pisah koma, harus 5 |
| `BOT_BUY_USD` | `50` | Nilai buy per ronde (minimum 50) |
| `BOT_TARGET_USD` | `500` | Target akumulasi buy per pair sebelum sell |
| `BOT_INTERVAL_SEC` | `300` | Jeda antar ronde buy (detik) |
| `BOT_DRY_RUN` | `0` | `1` = simulasi, tanpa claim/order |

## Catatan

- SDK resmi: [`polyester-sdk`](https://github.com/Fabric-Labs/polyester-sdk-python)
  versi `0.35.0` (minimum/latest testnet saat repo ini dibuat).
- Cron GitHub Actions bisa terlambat beberapa menit saat antre; itu normal.
- Kalau saldo USDT tidak cukup untuk ronde berikutnya, bot berhenti dengan
  pesan jelas. Run ulang setelah saldo cukup — progres hari itu dilanjutkan,
  bukan diulang dari nol.
- Paper asset testnet tidak punya nilai uang dan tidak menjamin reward/airdrop
  apa pun.

Mode `convert` menjual semua saldo non-USDT ke USDT; mode `run` menjalankannya otomatis setelah claim, sebelum trading.
