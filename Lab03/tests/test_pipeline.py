from pathlib import Path
import sys
import tempfile
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipeline import *


def main():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        df = test_fixture(root / 'fixture.csv')
        path = root / 'input.csv'
        df.to_csv(path, index=False)
        db = root / 'ci.duckdb'
        reports = root / 'reports'
        first = run_pipeline(path, db, reports)
        assert first['status'] == 'published'
        initial = get_table(db)
        second = run_pipeline(path, db, reports)
        assert second['status'] == 'published'
        assert get_table(db).equals(initial)
        corrupt_data(df).to_csv(path, index=False)
        dirty = run_pipeline(path, db, reports)
        assert dirty['status'] == 'published'
        assert dirty['rejected'] == 3 and not dirty['gx_input_ok']
        assert get_dlq_count(db) > 0 and get_table(db).equals(initial)
        print('## METRICS ##')
        print('IDEMPOTENCY_TEST_PASSED=True')
        print('DLQ_ERROR_COUNT=' + str(get_dlq_count(db)))
        print(f'DATA_QUALITY_SCORE={dirty["quality"]:.2f}')
        print(f'PIPELINE_DURATION_SEC={dirty["duration"]:.2f}')
        target = Path(__file__).resolve().parents[1] / 'ci_artifacts'
        target.mkdir(exist_ok=True)
        shutil.copy(reports / 'forecast.csv', target / 'forecast.csv')
        shutil.copy(reports / 'runs.jsonl', target / 'runs.jsonl')

if __name__ == '__main__':
    main()

# Проверка реакции CI на ошибку
raise AssertionError("Intentional CI failure test")
