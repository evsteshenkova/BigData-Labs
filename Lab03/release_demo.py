# Учебный деплой: версии файлов, canary и откат
from pathlib import Path
import shutil
import pandas as pd


def smoke(path):
    df = pd.read_csv(path)
    return (len(df) == 7 and df['day'].is_unique and df['forecast_admissions'].notna().all()
            and df['forecast_admissions'].ge(0).all())
def release(candidate, folder):
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    production = folder / 'production.csv'
    backup = folder / 'previous.csv'
    staging = folder / 'staging.csv'
    shutil.copy(candidate, staging)
    if production.exists():
        shutil.copy(production, backup)
    # Canary: проверяем первый день, не меняя опубликованную версию
    preview = pd.read_csv(staging).head(1)
    preview.to_csv(folder / 'canary.csv', index=False)
    if preview.empty or not preview['forecast_admissions'].ge(0).all() or not smoke(staging):
        if backup.exists():
            shutil.copy(backup, production)
        return False
    temp = folder / 'production.tmp'
    shutil.copy(staging, temp)
    temp.replace(production)
    return True
def demo(candidate, folder):
    folder = Path(folder)
    assert release(candidate, folder)
    before = (folder / 'production.csv').read_bytes()
    bad = pd.read_csv(candidate)
    bad.loc[0, 'forecast_admissions'] = -1
    bad.to_csv(folder / 'bad_candidate.csv', index=False)
    rejected = not release(folder / 'bad_candidate.csv', folder)
    unchanged = before == (folder / 'production.csv').read_bytes()
    assert rejected and unchanged
    return {'successful_release': True, 'bad_release_rejected': rejected, 'production_unchanged': unchanged}

if __name__ == '__main__':
    print(demo(Path('ci_artifacts/forecast.csv'), Path('ci_artifacts/release')))
