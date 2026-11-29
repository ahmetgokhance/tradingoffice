# Trade Office Lab – Windows kurulumu

Trade Office Lab kendi penceresi olan bir Windows programıdır. pump.fun ve diğer platformlardaki (Meteora, PumpSwap, LaunchLab ...) yeni tokenleri 7/24 kaydeder, 9 ajanlı karar hattıyla **kağıt üstünde** (gerçek para olmadan) alım-satım kararı verir ve her gece topladığı verilerle yeniden eğitilir.

> Gerçek para kullanılmaz ve cüzdan bağlanmaz. Canlı işlem ayrı bir adımdır; ancak senin açık onayınla ve kurallar birkaç gün boyunca örneklem dışı testleri geçtikten sonra eklenir.

## Kurulum
1. İndir: https://github.com/5r4y5gb8f2-ui/tradingoffice/releases/download/windows-latest/TradeOfficeLab-Setup.exe
2. Çalıştır. Windows "Bilgisayarınız korundu" derse **Ek bilgi → Yine de çalıştır** (program imzasız olduğu için bu uyarı çıkar).
3. Kurulumda önerilen iki seçeneği açık bırak: **Windows açılınca arka planda başlat** ve **Prizdeyken uykuya geçmesin**.

Yönetici izni gerekmez. Python vb. ayrıca kurmana gerek yoktur.

## Kullanım
- Pencereyi kapatınca program **kapanmaz**: saatin yanındaki tepsi simgesine iner ve kayda devam eder.
- Tamamen kapatmak için tepsi simgesine sağ tıkla → **Kapat (kaydı durdur)**.
- Programı yeniden açtığında **kaldığı yerden devam eder**: takipteki tokenler, cüzdan geçmişi, açık kağıt pozisyonlar ve kaçırılan gece eğitimi geri yüklenir. Veri dosyaları birkaç saniyede bir diske yazılır; elektrik kesilse bile en fazla birkaç saniyelik veri kaybolur.

## Ekranlar
- **Terminal:** canlı token akışı, seçili tokenin fiyat grafiği ve işlem akışı, 9 ajanın tek tek oyu ve son karar.
- **İşlemler:** kağıt bakiye eğrisi, açık ve kapanan pozisyonlar, çıkış nedenleri.
- **Ajanlar:** her ajanın ortalama skoru, veto oranı, en sık gerekçeleri.
- **Araştırma:** günlük walk-forward raporları, plasebo sonucu, kalıcı kurallar; "Şimdi eğit" düğmesi.
- **Kayıtlar / Ayarlar.**

## Veriler nerede?
`%USERPROFILE%\TradeOfficeLab` klasöründe (kaldırma işlemi bu klasörü silmez):
- `data\raw`, `data\raw_pools`: ham kayıtlar (10 dakikalık parçalar, gzip).
- `reports\daily`: her gecenin walk-forward ve plasebo raporu.
- `lab.sqlite`: kararlar ve kağıt işlemler. `state\engine.json`: cüzdan/geliştirici geçmişi.
- `settings.json`: ayarlar. `app.log`: hata kaydı; bir sorun olursa bu dosyayı gönder.

## İsteğe bağlı hızlandırma
Ücretsiz modda işlemler GeckoTerminal'den birkaç dakikada bir çekilir, karar ilk ~5. dakikada verilir. Daha erken karar için **Ayarlar** ekranına PumpPortal API anahtarı (içinde ~0.02 SOL) ya da özel bir Solana RPC adresi girebilirsin.

## Güncelleme
Aynı bağlantıdan yeni Setup.exe'yi indirip çalıştır. Veriler korunur.
