# الرفع على GitHub (مرة واحدة)
1. اعمل مستودع جديد **Public**.
2. Add file > Upload files: ارفع `index.html` و`update.py` و`requirements.txt` وفولدر `data`.
3. Settings > Pages > Source: اختار **GitHub Actions**.
4. Add file > Create new file، اكتب الاسم `.github/workflows/daily.yml` والصق محتوى الملف واحفظ.
5. لو المصدر بيطلب توكن: Settings > Secrets and variables > Actions > New repository secret باسم `EGX_TOKEN`.
6. تبويب Actions > daily > Run workflow.

رابط الصفحة بيظهر في Settings > Pages.
