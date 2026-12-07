# Rojgar Bull — Owned-Channel Archive Helper (Dry-Run Planner)

Ye chhota offline Node 22+ script (`archive-plan.mjs`) sirf aapke **khud ke Telegram channel** ke official **Telegram Desktop JSON export** se purani videos ka safe dry-run plan banata hai.

## Ye script kya KARTA hai aur kya NAHI karta

- **Telegram rule ka respect:** Telegram bots ko kisi channel ya group ki purani arbitrary history automatically nahi deta. Isliye ye helper **koi ID probing, MTProto user-session bypass, scraping, ya hidden history fetch nahi karta**.
- **100% Offline & Dry-Run:** Script sirf aapke local export folder ke `result.json` aur local files ka metadata (`lstat`/`realpath`) check karta hai. Koi network call, koi Telegram API call, koi credential read, koi video bytes read, aur koi auto-publish **nahi** hota.
- **Path-Traversal Safe:** Export folder ke bahar jaane wale paths (`../`, absolute paths, symlinks pointing outside export root) ko turant skip karta hai.
- **Metadata-only limitation (zaroori baat):** Sirf `result.json` ka text/metadata backend ke liye kaafi **nahi** hota — kyunki Telegram Desktop export mein bot ka `file_id` / `file_unique_id` nahi hota. Playback aur staging ke liye actual video file ya message ko owner-only Main Bot DM par bhejna zaroori hai.

---

## Step 1: Apne Channel ka Official Export nikalo (Telegram Desktop)

1. Telegram Desktop par apna **owned channel** kholo.
2. Top-right **3 dots (⋮)** -> **Export chat history** par click karo.
3. Settings select karo:
   - **Format:** `Machine-readable JSON` (zaroori — isse `result.json` banega)
   - **Media:** **Video files** (aur agar `.mkv`/`.ts` documents hain to **Files** bhi) tick karo
   - **Size limit:** slider ko max kar do taaki badi videos skip na hon
4. Export poora hone par ek folder milega jismein `result.json` aur `video_files/` honge.

---

## Step 2: Dry-Run Plan chalao (Node 22+)

```bash
# Readable summary + eligible list + skipped reasons:
node archive-plan.mjs /path/to/telegram-export-folder

# Machine-readable JSON output:
node archive-plan.mjs /path/to/telegram-export-folder --json

# JSON plan kisi bahar ke folder mein save karna (export folder read-only rehta hai):
node archive-plan.mjs /path/to/telegram-export-folder --out /tmp/rojgarbull-plan.json

# Agar multi-chat account export hai, to sirf ek owned channel select karo:
node archive-plan.mjs /path/to/full-export --chat-id 1234567890
```

Dry-run output mein aapko milega:
- **Eligible files:** kaunsi videos valid hain (`.mp4`, `.mkv`, `.ts`, `.m2ts`, `.mov`, `.webm`, etc.), unka size, duration review flag, MPEG-TS flag, parsed `Course / Subject / Topic / Title`, aur **40-40 videos ke batches** (backend `BATCH_CAP = 40` ke hisaab se).
- **Skipped reasons:** GIF/animation, round video notes, non-video files, 0-byte files, missing files, duplicate IDs/paths, unsafe paths, ya `"File not included"` metadata-only entries.
- **Explicit limitations:** agar kuch videos export mein download nahi hui thin (`File not included` / `exceeds maximum size`), ya >50 MiB / >2 GiB hain, to script clearly alert dikhata hai.

---

## Step 3: Approved Videos ko Owner-Only Main Bot DM mein bhejo (Staged First)

Dry-run list dekh kar sirf wahi videos select karo jinhe aap website par laana chahte ho:

### Option A — Sabse Fast (Zero Re-Upload: Direct Forward)
1. Telegram par apna owned channel kholo.
2. Approved old video messages select karo (**ek baar mein max 40 videos** taaki ek clean batch bane).
3. Unhe seedha apne **Main Bot ke private DM** mein **Forward** kar do (sirf `TELEGRAM_OWNER_ID` wale owner DM se hi accept hota hai).
4. Original caption aur video bytes Telegram par hi reh kar turant stage ho jaate hain (re-upload ki zaroorat nahi).

### Option B — Local Exported Files Upload (DM Drag & Drop)
1. Agar forward nahi karna (ya caption theek karke bhejna hai), to dry-run list ke approved local files ko apne **Main Bot ke private DM** mein upload karo.
2. Clean course mapping ke liye video caption mein plan ka `suggestedCaption` format use kar sakte ho:
   ```text
   Course: SSC GD 2026
   Subject: Maths
   Topic: Percentage
   Title: Class 01 - Basics
   ```
3. Note: Telegram Desktop se manual DM upload standard account mein **2 GB** (Premium mein **4 GB**) tak chalta hai.

---

## Step 4: Review & 1-Click Publish (Auto-Publish NAHI hota)

- Har video jo owner DM mein aati hai, wo pehle **`Owner imports` (`owner_import`)** ke **STAGED batch** mein jaati hai — public website par turant live **nahi** hoti.
- Main Bot aapko Telegram DM mein batch summary + inline buttons (**Preview / Publish / Discard**) bhejta hai (aur yahi batch Admin Panel -> **Reader Bots & Staging** mein bhi dikhta hai).
- Jab aap list verify kar lo, tab **Publish** dabao — tabhi videos website par live hongi.

---

## Tests kaise chalayein

```bash
node --test tests/archive-plan.test.mjs
```
