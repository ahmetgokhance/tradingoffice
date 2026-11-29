# Sonuçlar: 29 Kasım 2026, ilk uzun kayıt (pump.fun)

## Kısa özet
- **Örneklem dışı testi geçen kural: 0.** 4 karar anında toplam ~48 milyon hipotez taradık. Plasebo testi (sonuçlar rastgele karıştırılmış veri) de 2 farklı tohumda 0 kural geçirdi. Yani bugünkü veride güvenilir, para kazandıran bir "alım kuralı" bulunamadı.
- **Her yeni tokeni körü körüne almak zarar ettiriyor.** Komisyon ve kayma dahil işlem başına ortalama -%2 ile -%4 arası, ortanca -%4,5. En iyi %2'lik dilim çıkarılınca -%6 ile -%8 arası.
- **Ana engel veri hızı.** Ücretsiz GeckoTerminal kaynağı dakikada ~30 istekle sınırlı. 6 saatte görülen 1.811 tokenin yalnızca **445'inin** işlem verisi eksiksiz toplanabildi ve bunlar da çoğunlukla ilk ~1,5 saatten. Bu kadar az veriyle bir kuralın gerçek mi şans mı olduğu ayırt edilemiyor.

## Veri
| | |
|---|---|
| Kayıt | 12:42–17:12 UTC (GitHub Actions, run 46263599207) |
| Görülen yeni token | 1.811 |
| İşlem verisi tam olan | 445 (903'ü kuyruk sınırı yüzünden atlandı) |
| Eğrinin %50'sini geçen ya da migrasyon yapan ("kazanan") | %8,8 |
| Migrasyon yapan | %0,9 |

## Ne denendi
- Karar anları: 30, 60, 120 ve 300. saniye. Her biri için 45 özellik var: dev alımı, holder payları, alım/satım akışı, tekil cüzdan, momentum, bundle, sosyal hesaplar, akıllı/bot cüzdanlar, saat, lansman yoğunluğu.
- Tekli koşullar, ikili kombinasyonlar ve üçlülere ışın araması, 60 çıkış kuralıyla birlikte (kâr al, stop, süre, takip eden stop). Toplam **48.073.200 test**.
- Zaman sırasına göre bölme: eğitim %60, doğrulama %20, test %20. Aralarında 5 dakikalık boşluk bırakıldı (30 dakika bu kadar kısa veride doğrulama setini boşaltıyordu).
- Bir kuralın geçmesi için koşullar:
  - Benjamini-Hochberg düzeltmesinden geçmeli.
  - En iyi %2'lik işlemler atılınca da kârlı kalmalı.
  - Doğrulamada ve testte, "hepsini al" stratejisini istatistiksel olarak geçmeli.

## Sonuçlar
| | Gerçek veri | Plasebo 1 | Plasebo 2 |
|---|---|---|---|
| Çoklu test düzeltmesinden geçen | ~3,2 milyon | ~1,2 milyon | ~0,4 milyon |
| En iyi %2 atılınca kârlı kalan | **0** | 0 | 0 |
| Doğrulama + test geçen | **0** | 0 | 0 |

İlk satırdaki büyük sayılar plasebo veride de çıkıyor. Bunların sebebi 268x ve 828x gibi birkaç uç işlem. Uç değerler çıkarılınca hiçbir kural ayakta kalmıyor. Bu, testin doğru çalıştığını gösteriyor: şans eseri bulunan kuralları eliyor.

## "Neden yükseldi?" sorusuna dair bulgular (betimsel; kâr kuralı değil)
Kazanan tokenler 60. ve 300. saniyede şu özelliklerde belirgin şekilde farklı. Fark hem ilk %60'lık dilimde hem son %40'lık dilimde aynı yönde (AUC 0,5 = fark yok, 1 = mükemmel ayrım):

| Özellik (300. sn) | AUC ilk %60 | AUC son %40 |
|---|---|---|
| İlk 10 cüzdanın payı | 0,91 | 0,90 |
| Toplam alım (SOL) | 0,92 | 0,79 |
| Alım sayısı | 0,91 | 0,78 |
| Tekil alıcı | 0,90 | 0,79 |
| Holder sayısı | 0,90 | 0,84 |
| En büyük tek alım | 0,86 | 0,77 |

Kısacası ilk dakikalarda çok sayıda farklı cüzdan büyük alımlar yapıyorsa token büyük ihtimalle yükseliyor. Ancak bu hareketin büyük kısmı o anki fiyata zaten yansımış oluyor. Bu yüzden "kazananı tanımak", ondan sonra "kâr etmek" anlamına gelmiyor; arama da bunu doğruladı.

## Ajanlarla kağıt üstü tekrar oynatma (aynı veri)
| | Karar | Veto | Alım | Ortalama | Ortanca |
|---|---|---|---|---|---|
| 60. sn | 445 | 174 | 8 | +%36 (tek bir işlem yüzünden) | -%11 |
| 300. sn | 445 | 252 | 2 | -%11 | -%11 |

İşlem sayısı anlamlı bir sonuç için çok düşük. 60. saniye kararı ücretsiz veri kaynağıyla gerçekte mümkün değil, çünkü ilk veri ~5. dakikada geliyor.

## Sonraki adım önerileri
1. **Daha hızlı veri kaynağı.** Ücretli seçenekler mevcut, ama maliyetli:
   - PumpPortal işlem akışı kullanıma göre ücretlendiriliyor: her 10.000 işlem için 0,01 SOL. Bağlı cüzdanda en az 0,02 SOL bulunması gerekiyor.
   - Tüm tokenleri 30 dakika boyunca izlemek günde ~0,5–0,7 SOL tutar (SOL ~130 $ iken ~65–90 $). Yalnızca ilk 2–5 dakikayı izlemek günde ~20–40 $ tutar.
   - Kârlı bir sinyal görülene kadar ücretsiz kaynaklarla devam etmeyi öneriyoruz: bilgisayardaki program ve bulut aynı anda veri topluyor.
2. Bilgisayardaki programın 7/24 çalışması, ardından günlük walk-forward. Bir kural ancak en az 2 farklı günde testi geçerse kalıcı olur.
3. Diğer platformların (Meteora, PumpSwap, LaunchLab, Bags) kaydı ~18:30 UTC'de biter ve aynı şekilde analiz edilecek.

---

# Diğer platformlar (Meteora, PumpSwap, LaunchLab, Bags …): ilk uzun kayıt

- Toplanan havuz: **487**. Dağılım: meteora-damm-v2 169, pumpswap 163, meteora-dbc 93, raydium-launchlab 20, stonkfun 15, bags-fm 9, diğerleri 16.
- **Testi geçen kural: 0.** Toplam ~24 milyon hipotez tarandı. Plasebo testleri de (2 tohum) 0 kural geçirdi.
  - 120. ve 300. saniyede: ~12'şer milyon test.
  - 60. saniye için veri yetmedi: GeckoTerminal yeni havuzları çoğunlukla 1–2 dakika gecikmeyle listeliyor.
- **Hepsini al** stratejisinin sonucu:
  - Ortanca işlem -%5.
  - En iyi %2 çıkarılınca ortalama -%40 ile -%60 arası. Bu platformlarda likidite çok düşük, bu yüzden kayma ve çöküşler pump.fun'dan daha sert.
  - Ham ortalamayı tek bir uç değer bozuyor: USD fiyat serisindeki bir hata, bir havuzda 17.000x gibi gerçek dışı bir sıçrama üretiyor. Bu yüzden ortalama yerine ortanca ve uç değerler atılmış ortalama raporlanıyor.

**Sonuç:** İki kaynakta da ilk gün verisi, "körü körüne al" stratejisinin zarar ettiğini ve henüz güvenilir bir kâr kuralı olmadığını gösteriyor. Sistem ücretsiz kaynaklarla her gün veri biriktirip gece yeniden test edecek. Bir kural en az 2 farklı günde örneklem dışı testi geçmeden canlı kararlarda kullanılmayacak.
