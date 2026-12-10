# Step 1: Telegram videos -> Database -> Streaming

Ye step PHP website ke bina bhi chalta hai. Isse tu apne purane videos ko DB me
daal sakta hai aur browser me stream karke test kar sakta hai.

## Bot nahi, user account kyun?
Telegram **Bot** purane channel messages list nahi kar sakta, aur Bot API me
20 MB ki limit hoti hai. Isliye ek **alag Telegram account** (Telethon se) use
hota hai: wo channel ke saare videos dekh sakta hai aur 2 GB tak stream karta hai.

## 1. Telegram taiyari
1. Ek naya Telegram number/account bana (personal number mat use kar).
2. Is account ko apne saare course channels me add kar (member kaafi hai).
3. https://my.telegram.org -> "API development tools" -> app bana -> `api_id` aur `api_hash` le.

## 2. Server / PC setup
```bash
cd course-platform
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # phir .env me apni values bhar
```
`STREAM_SECRET` ke liye:
`python -c "import secrets; print(secrets.token_hex(32))"`

## 3. Telegram login (ek hi baar)
```bash
python login.py
```
Phone number, OTP aur (agar ho to) 2FA password daal. Ye channels ki list bhi
dikhata hai, jisme **channel ka ID** (jaise `-1001234567890`) milega. Use note kar.

## 4. Database
```bash
mysql -u root -p < schema.sql
mysql -u root -p -e "CREATE USER 'course_user'@'localhost' IDENTIFIED BY 'STRONG_PASS';
GRANT ALL ON course_platform.* TO 'course_user'@'localhost';"
```
`.env` me `DB_USER / DB_PASS / DB_NAME` wahi daal.

Course banane ke liye (ya baad me admin panel se):
```sql
INSERT INTO courses (title, description, position) VALUES ('UP GK', 'Full course', 1);
-- id dekh: SELECT id, title FROM courses;
```

## 5. Purane videos ko DB me daalna
**Tarika A (recommended): pehle CSV, check karke import**
```bash
python index_channel.py --channel -1001234567890 --csv up_gk.csv
# up_gk.csv Excel/Sheets me khol: title theek kar, jo video nahi chahiye wo row hata
python import_csv.py --csv up_gk.csv --course-id 1 --free-first 1
```
`--free-first 1` pehle lecture ko free demo bana deta hai.

**Tarika B: seedha DB me**
```bash
python index_channel.py --channel -1001234567890 --course-id 1
```

Dobara chalane par jo video DB me pehle se hai wo skip hota hai.
Title caption ki pehli line se aata hai; caption nahi ho to file name se.

## 6. Streaming test
```bash
uvicorn streamer:app --host 127.0.0.1 --port 8000
```
(Sirf **ek worker** chala, `--workers` mat badha: ek Telegram session ek hi process me chalta hai.)

Doosre terminal me:
```bash
python make_url.py -1001234567890 <message_id>
```
Jo URL aaye use browser me khol. Video chalna chahiye, aur seek (aage-peeche) bhi.
URL 5 minute me expire hota hai (`403 Link expired` aaye to naya bana).

## Dhyan rakh
- Video ko kisi dusre channel me **forward** karega to `message_id` badal jayega. Tab DB dobara index kar.
- Channel ID hamesha `-100...` wale format me.
- `.env` aur `*.session` file kisi ko mat de aur git me mat daal, session file se tere account ka access milta hai.
- Har video ki original copy apne paas rakh.
