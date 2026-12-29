# V5 — Supabase'siz köprü (29 Aralık 2026)

    Claude / ChatGPT / Gemini  ->  gateway (Render, /mcp)  ->  WebSocket hub (aynı servis, /agent)  <-  PC'deki v5_agent.py

- Bilgisayar gateway'e **dışarıya doğru** tek bir WebSocket açar; port açılmaz, sorgulama yok, Supabase yok.
- Komutları çalıştıran ve bütün güvenlik kuralları **V4 köprüsünün kendisi** (`bridge_agent.py` + `v4_safe_*`). V5 yalnızca taşıma katmanını değiştirir.
- V4 dokunulmadan kalır. `UPSTREAM` ayarlanmazsa gateway eskisi gibi Supabase'e gider.

## Güvenilirlik
- Her komutun gateway'in ürettiği bir kimliği var (`v5-...`). Ajan çalıştırdığı kimlikleri `v5_agent.sqlite3`'te tutar; aynı kimlik ikinci kez gelirse **yeniden çalıştırmaz**, kayıtlı sonucu gönderir.
- Komut çalışırken bağlantı ya da ajan koparsa komut "kesildi, yeniden çalıştırılmadı" sonucu döner (çift çalışma yerine güvenli taraf).
- Bağlantı koparsa ajan 2 → 60 sn artan aralıkla yeniden bağlanır; gateway bitmemiş komutları yeniden gönderir, ajan onaylanmamış sonuçları yeniden gönderir.
- Cihaz bağlı değilse komut hiç kabul edilmez (`device_offline`): "gitti mi gitmedi mi" belirsizliği yok.
- Ajan 25 sn'de bir ping atar: Render'ın ücretsiz servisi uyumaz.

## Cihazlar ve istemciler
- `device`: `main` (MAIN-PC / ASUS), `second` (SECOND-PC), `casper` (CASPER).
- Her cihazın kendi ajan şifresi, her istemcinin (claude, chatgpt, gemini) kendi MCP şifresi var; denetim kaydında `client` alanı kimin çağırdığını gösterir.

## Render ortam değişkenleri (mevcutlara ek)
| Ad | Değer |
|---|---|
| `UPSTREAM` | `v5_hub` |
| `V5_AGENT_TOKENS` | `{"MAIN-PC": "<şifre1>", "CASPER": "<şifre2>"}` |
| `MCP_CLIENT_TOKENS` | `{"chatgpt": "<şifre3>", "gemini": "<şifre4>"}` (Claude için `CLAUDE_MCP_TOKEN` aynen) |

Şifre üretmek (her biri için ayrı, en az 24 karakter): `py -3 -c "import secrets;print(secrets.token_urlsafe(32))"`

## Bilgisayarda kurulum (önce ASUS)
1. `pip install websockets`
2. `v5_agent.py` dosyasını `C:\Users\TANSEL\Desktop\ChatGPTBridge\` içine koy (bridge_agent.py'nin yanına).
3. `%LOCALAPPDATA%\ChatGPTBridge\v5_agent.json`:
   `{"hub_url": "wss://<servis>.onrender.com/agent", "device": "MAIN-PC", "token": "<şifre1>"}`
4. Kontrol: `py -3 v5_agent.py --check` → komut listesi yazar, çıkar.
5. Çalıştır: `py -3 v5_agent.py`. Kalıcı olması için Görev Zamanlayıcı'da oturum açılınca başlat.
6. Eski V4 worker'ını (bridge_agent.py polling) **durdur**: Supabase'e boşuna istek atmasın.

## Kabul testi
`gateway_health` → `devices` içinde `MAIN-PC` bağlı görünmeli; `pc_status(device="main")` → `completed`.

## Testler
- `python -m unittest test_gateway` (V4 davranışı, 36 test)
- Uçtan uca (sahte köprüyle): `test_v5/` — gateway + ajan + Claude/ChatGPT/Gemini şifreleri, çevrimdışı cihaz, yanlış şifre, kesilen komutun tekrar çalışmaması.

## Açık kalanlar
- Gemini'nin özel uygulaması OAuth istiyor; şimdilik sabit şifre var. Gemini'de özellik açılınca OAuth eklenecek.
- Komut tablosu gateway belleğinde: Render yeniden başlarsa beklemedeki sonuçlar kaybolur (komutlar ikinci kez çalışmaz).
- Render'ın 750 saati `futures-datahub-api` ile paylaşılıyor; datahub sürekli açıksa saat yetmez.

## OAuth (Claude / ChatGPT / Gemini bağlayıcı ekranları için)
- Bağlayıcı ekranları sabit şifre kabul etmediği için gateway tek kullanıcılı OAuth 2.1 sunar: PKCE (S256), dinamik istemci kaydı (`/register`), `/authorize`, `/token`, `/.well-known/...`.
- Onayı yalnızca sahibi verir: `/authorize` sayfası `OAUTH_OWNER_PASSWORD` sorar (en az 12 karakter). 10 dakikada 5 hatalı denemeden sonra kilitlenir.
- Veritabanı yok: istemci kimliği, kod ve tokenlar HMAC ile imzalı. İmza anahtarı `OAUTH_SIGNING_KEY` (yoksa mevcut ajan/istemci şifrelerinden türetilir). Anahtar değişirse bütün OAuth tokenları geçersiz olur (iptal yöntemi).
- Erişim tokenı 1 saat, yenileme tokenı 90 gün. Eski sabit şifreler de çalışmaya devam eder.
- `OAUTH_OWNER_PASSWORD` tanımlı değilse OAuth kapalıdır, davranış eskisi gibidir.
- Bağlayıcı adresi: `https://<servis>.onrender.com/mcp`
