# VILLAN PUBLIC BOT (public-v9)

Public channel + group banane, connect karne aur sab par broadcast/pin karne wala bot.

## Kya-kya karta hai

1. **Koi bhi public user** `/create` ya Create button dabaye to bot auto name/username se
   ek **public channel** aur ek **public group** banata hai.
   Username owner ke diye **1 base username** se milta-julta banta hai
   (jaise base `villanupdates` ho to `villanupdates4821`, `villanupdates7392group`),
   khali wala check karke.
2. User dono me **full admin** hota hai — sab kar sakta hai.
3. **Koi bhi apna channel/group add** kar sakta hai: pehle bot ko admin banao,
   phir bot me Add button dabakar `@username` bhejo.
4. **Owner apni main ID se** Broadcast button dabakar jo message bheje
   (text/photo/video/PDF, bahot sare ek-ek karke), wo sare connected
   group + channel dono par jata hai.
5. **Pin button**: owner jo **single text** bheje, wahi sab jagah jaakar pin ho jata hai.
   Video/PDF ke sath wala text pin nahi hota.
6. **Copyright monitor**: roz subah 9 baje sab connected channels check hote hain. Kisi par copyright/restriction/ban aaye to `UPDATES_CHANNEL_ID` wale updates channel me update post hota hai — channel link + creator ka username (numeric ID nahi) ke sath, ek baar, roz repeat nahi aur owner ko DM bhi jata hai. Owner Panel se abhi check bhi kar sakte ho. **Remove Copyright** button (alert message par bhi, Owner Panel me bhi) copyright wale channel ko confirm karke delete kar deta hai — sirf owner daba sakta hai, aur sirf wahi channel delete hoga jiska owner creator account hai.
7. **Daily broadcast**: owner button se ek message set kare, wahi roz
   **subah 9, dopahar 2, raat 7 (IST)** sare channels me automatic jata hai.

8. **YouTube Live Stream** (LIVE-STREAM repo se): Owner Panel / menu me **🔴 Live Stream Chalao** button hai. Google Drive folder ke MP4 videos loop me YouTube live chalega, **⏹ Live Band Karo** se band hoga. Sirf owner chala sakta hai. Env: `DRIVE_FOLDER_ID`, `YOUTUBE_STREAM_KEY` (key kabhi log me nahi dikhti). Server par ffmpeg chahiye (Dockerfile me hai).

9. **Per-user Login** — env me session nahi dalna. Har user bot me 🔐 Login karke apne account se login karega (number + OTP), usi ke account se uske 10 channel banenge, wahi owner hoga. Session DB me encrypted save hoti hai, /logout kabhi bhi.

## Zaroori baat (sach)

- Channel/group **bot se nahi banta**. `SESSION_STRING` wale **dusre account** se banta hai,
  wahi creator/owner rehta hai. User ko full admin milta hai, ownership transfer nahi hota.
- **Main account ka session kabhi mat lagana.** Hamesha dusra account.
- Ek user 24 ghante me 1 baar create kar sakta hai (`CREATE_COOLDOWN_HOURS` se badlo),
  warna creator account par Telegram limit/ban ka risk hai. Owner par limit nahi hai.
- Daily broadcast sirf **channels** me jata hai. Broadcast/Pin group + channel dono par.

## Setup

`.env.example` dekho, ye env bharo:

| Env | Matlab |
|---|---|
| `API_ID` / `API_HASH` | my.telegram.org se |
| `BOT_TOKEN` | BotFather se naye bot ka token |
| `OWNER_ID` | Tumhari main ID ka numeric ID |
| `PORT` | Health server port (default 8000) |
| `DRIVE_FOLDER_ID` / `YOUTUBE_STREAM_KEY` | YouTube live ke liye Drive folder ID aur stream key |
| `UPDATES_CHANNEL_ID` | Updates channel ID jahan copyright update jayega (bot ko wahan admin banao) |
| `BACKUP_CHAT_ID` | Private channel ID jahan bot admin ho — data.db backup wahan jayega, redeploy par restore hoga |

Run:

```bash
pip install -r requirements.txt
python main.py
```

Log me `VERSION: public-v9` dikhe to bot chal gaya.

## Commands

- `/start` — button menu
- `/create` — public channel + group banao
- `/add` — apna channel/group connect karo
- `/mychats` — mere connected chats
- Owner: `/panel`, `/broadcast`, `/pin`, `/daily`, `/setbase`
- `/cancel` — mode band karo
