# Общие функции: чтение, проверка и загрузка
from pathlib import Path
import hashlib
import json
import logging
import os
import shutil
import subprocess
import time
import pandas as pd
import numpy as np
import duckdb
import holidays
import great_expectations as gx
from prefect import flow, task, get_run_logger
from prefect.context import get_run_context
from prefect.cache_policies import NO_CACHE

# Столбцы исходного файла
COLUMNS = ['patient_id', 'age', 'gender', 'blood_pressure', 'cholesterol',
           'bmi', 'diabetes', 'hypertension', 'medication_count',
           'length_of_stay', 'discharge_destination', 'readmitted_30_days']

# Числовые поля и поля, где допустимы только целые числа
NUMERIC = ['patient_id', 'age', 'cholesterol', 'bmi', 'medication_count', 'length_of_stay']
INTEGER = ['patient_id', 'age', 'cholesterol', 'medication_count', 'length_of_stay']

# Состав таблицы после проверки
CLEAN_COLUMNS = ['idempotency_key'] + COLUMNS + ['admission_date']

# Условные даты для проверки пайплайна
START = pd.Timestamp('2025-01-01')
DAYS = 90
ROOT = Path(__file__).resolve().parent
def prepare_input(path):
    # Проверяем исходную схему, не добавляем недостающие поля автоматически
    # Читаем CSV и проверяем, что состав столбцов не изменился
    df = pd.read_csv(path)
    if set(df.columns) != set(COLUMNS):
        raise ValueError('Неожиданные столбцы исходного файла: ' + str(df.columns.tolist()))
    # ID должны быть числами
    ids = pd.to_numeric(df['patient_id'], errors='raise')
    if ids.isna().any() or ids.duplicated().any():
        raise ValueError('В исходном файле нужны уникальные идентификаторы')
    # Дата зависит от ID и не меняется при повторной загрузке
    df['admission_date'] = START + pd.to_timedelta((ids * 37) % DAYS, unit='D')
    return df


def calendar_data():
    # Создаём календарь на 90 дней истории и ещё 7 дней для прогноза
    dates = pd.date_range(START, periods=DAYS + 7)
    # Получаем признак праздника из библиотеки holidays
    ru_holidays = holidays.country_holidays('RU', years=[2025])
    return pd.DataFrame({'day': dates, 'weekday': dates.dayofweek,
                         'is_holiday': [int(d.date() in ru_holidays) for d in dates]})
def key(patient_id):
    return hashlib.sha256(f'hospital_readmissions:{int(patient_id)}'.encode()).hexdigest()


def digest(row):
    return hashlib.sha256(row.encode('utf-8')).hexdigest()
def cast_data(df):
    df = df.copy()
    # Преобразуем числа. Если преобразовать не удалось, получим NaN
    for column in NUMERIC:
        df[column] = pd.to_numeric(df[column], errors='coerce')
    # С датой поступаем так же: невалидные даты превратятся в NaT
    df['admission_date'] = pd.to_datetime(df['admission_date'], errors='coerce')
    return df


def rules(df):
    # Для каждого условия получим столбец True/False
    checks = {}
    for column in COLUMNS + ['admission_date']:
        checks[column + ': not null'] = df[column].notna()
    checks['patient_id > 0'] = df['patient_id'].ge(1)
    # Проверяем, что целочисленные поля не содержат дробных значений
    for column in INTEGER:
        checks[column + ': integer'] = df[column].mod(1).eq(0)
    # Проверяем заданные для эксперимента диапазоны
    checks['age range'] = df['age'].between(0, 120)
    checks['cholesterol range'] = df['cholesterol'].between(1, 1000)
    checks['bmi range'] = df['bmi'].between(1, 100)
    checks['medication_count range'] = df['medication_count'].ge(0)
    checks['length_of_stay range'] = df['length_of_stay'].ge(1)
    # Проверяем допустимые категории
    checks['gender category'] = df['gender'].isin(['Male', 'Female', 'Other'])
    for column in ['diabetes', 'hypertension', 'readmitted_30_days']:
        checks[column + ': category'] = df[column].isin(['Yes', 'No'])
    checks['destination category'] = df['discharge_destination'].isin(['Home', 'Rehab', 'Nursing_Facility'])
    checks['blood_pressure format'] = df['blood_pressure'].astype('string').str.fullmatch(r'\d+/\d+', na=False)
    checks['date in calendar'] = df['admission_date'].isin(calendar_data()['day']) & df['admission_date'].lt(START + pd.Timedelta(days=DAYS))
    # Собираем все условия в одну таблицу
    return pd.DataFrame(checks).fillna(False).astype(bool)
def split_rows(df):
    # Удаляем дубликаты
    unique = df.drop_duplicates().copy()
    duplicates = len(df) - len(unique)
    # Проверяем типы, диапазоны и повторяющиеся ID
    checked = cast_data(unique)
    matrix = rules(checked)
    matrix['no conflicting IDs'] = ~checked['patient_id'].duplicated(keep=False)
    # Строка пригодна, только если все условия True
    valid = matrix.all(axis=1)
    good = checked.loc[valid].copy()
    bad = unique.loc[~valid].copy()
    # Собираем названия проваленных проверок для каждой отклонённой строки
    reasons = []
    for _, row in matrix.loc[~valid].iterrows():
        reasons.append('; '.join(row.index[~row]))
    bad['reason'] = reasons
    for column in INTEGER:
        good[column] = good[column].astype('int64')
    # Создаём постоянный ключ из ID пациента
    good['idempotency_key'] = good['patient_id'].map(key)
    return good[CLEAN_COLUMNS], bad, duplicates
def init_db(db):
    # Открываем (или создаём) локальную базу
    with duckdb.connect(str(db)) as con:
        con.execute("""CREATE TABLE IF NOT EXISTS admissions (
            idempotency_key VARCHAR PRIMARY KEY, patient_id BIGINT,
            age INTEGER, gender VARCHAR, blood_pressure VARCHAR, cholesterol INTEGER,
            bmi DOUBLE, diabetes VARCHAR, hypertension VARCHAR, medication_count INTEGER,
            length_of_stay INTEGER, discharge_destination VARCHAR, readmitted_30_days VARCHAR,
            admission_date DATE)""")
        # Здесь будут храниться только отклонённые записи с объяснением ошибки
        con.execute("""CREATE TABLE IF NOT EXISTS dlq (
            error_key VARCHAR PRIMARY KEY, reason VARCHAR, payload VARCHAR)""")
        # Календарь хранится отдельно, чтобы потом связать его с госпитализациями
        cal = calendar_data()
        con.register('cal', cal)
        con.execute('CREATE OR REPLACE TABLE calendar AS SELECT CAST(day AS DATE) AS "day", weekday, is_holiday FROM cal')


def get_table(db, table='admissions'):
    # Имена таблиц задаются только кодом лабораторной
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute(f'SELECT * FROM {table} ORDER BY 1').df()


def get_row_count(db):
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute('SELECT count(*) FROM admissions').fetchone()[0]


def get_dlq_count(db):
    with duckdb.connect(str(db), read_only=True) as con:
        return con.execute('SELECT count(*) FROM dlq').fetchone()[0]
def upsert(db, df, fail=False):
    if df.empty:
        return get_row_count(db)
    with duckdb.connect(str(db)) as con:
        # Передаём DataFrame в DuckDB как временную таблицу
        con.register('incoming', df[CLEAN_COLUMNS])
        # Начинаем транзакцию: либо сохраняем всё, либо откатываем
        con.execute('BEGIN TRANSACTION')
        try:
            # Повторный ключ обновляет строку, новый ключ добавляется
            con.execute('INSERT OR REPLACE INTO admissions SELECT * FROM incoming')
            # Искусственный сбой нужен для проверки отката.
            if fail:
                raise RuntimeError('Тестовый сбой до COMMIT')
            con.execute('COMMIT')
        # Если что-то пошло не так, отменяем изменения
        except Exception:
            con.execute('ROLLBACK')
            raise
    return get_row_count(db)
def save_snapshot(db, path):
    path = Path(path)
    # Снимок с таким именем пересоздаём
    path.unlink(missing_ok=True)
    with duckdb.connect(str(db), read_only=True) as con:
        # Подготавливаем путь для SQL и выгружаем таблицу в Parquet
        target = str(path).replace("'", "''")
        con.execute(f"COPY (SELECT * FROM admissions ORDER BY idempotency_key) TO '{target}' (FORMAT PARQUET)")


def restore_snapshot(db, path):
    with duckdb.connect(str(db)) as con:
        con.execute('BEGIN TRANSACTION')
        try:
            # В транзакции заменяем текущую таблицу содержимым снимка
            con.execute('DELETE FROM admissions')
            con.execute('INSERT INTO admissions SELECT * FROM read_parquet(?)', [str(path)])
            con.execute('COMMIT')
        except Exception:
            con.execute('ROLLBACK')
            raise
def corrupt_data(df):
    # Создаём заведомо неверные записи с новыми ID, чтобы не портить исходные
    bad = df.iloc[:3].copy()
    # Задаём новые ID, чтобы не спутать ошибочные строки с исходными
    bad['patient_id'] = [int(df['patient_id'].max()) + i for i in [1,2,3]]
    bad['age'] = bad['age'].astype(float)
    # Вносим три разных нарушения
    bad.loc[bad.index[0], 'age'] = -5
    bad.loc[bad.index[1], 'readmitted_30_days'] = 'Unknown'
    bad.loc[bad.index[2], 'age'] = np.nan
    # Добавляем ошибки и одну точную копию корректной строки
    return pd.concat([df, bad, df.iloc[:1]], ignore_index=True)
def add_dlq(db, rejected):
    # Если ошибок нет, записывать ничего не будем
    if rejected.empty:
        return
    errors = []
    # Сохраняем исходные поля строки и причины отказа
    for _, row in rejected.iterrows():
        reason = row['reason']
        payload = row.drop(labels='reason').to_json(date_format='iso', force_ascii=False)
        errors.append((digest(reason + payload), reason, payload))
    # Повтор одной и той же ошибки не должен создавать дубль в DLQ
    with duckdb.connect(str(db)) as con:
        con.executemany('INSERT OR IGNORE INTO dlq VALUES (?, ?, ?)', errors)
def normalize_schema(df):
    # Список столбцов, которые нужны нашему пайплайну
    expected = COLUMNS + ['admission_date']
    df = df.copy()
    warnings = []
    # Поддерживаем известную старую версию схемы
    if 'stay_days' in df.columns and 'length_of_stay' not in df.columns:
        df = df.rename(columns={'stay_days': 'length_of_stay'})
        warnings.append('Использована совместимая схема v1: stay_days')
    # Сравниваем ожидаемый состав с фактическим
    missing = sorted(set(expected) - set(df.columns))
    extra = sorted(set(df.columns) - set(expected))
    # Без обязательных столбцов продолжать обработку нельзя
    if missing:
        raise ValueError('Schema drift: отсутствуют ' + ', '.join(missing))
    if extra:
        warnings.append('Schema drift: дополнительные поля не используются: ' + ', '.join(extra))
    return df[expected], warnings
def gx_checks(df, report):
    # Great Expectations проверяет весь набор. Построчная матрица нужна для DLQ
    # Подключаем DataFrame к временному контексту GX
    context = gx.get_context(mode='ephemeral')
    source = context.data_sources.add_pandas(name='pandas_source')
    asset = source.add_dataframe_asset(name='admissions')
    batch = asset.add_batch_definition_whole_dataframe('all_rows')
    # Создаём набор проверок
    suite = gx.ExpectationSuite(name='hospital_quality')
    # Сначала проверяем отсутствие пропусков
    for column in ['patient_id', 'age', 'bmi', 'length_of_stay', 'readmitted_30_days', 'admission_date']:
        suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=column))
    # Проверяем уникальность, диапазоны и допустимые значения
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column='patient_id'))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(column='age', min_value=0, max_value=120))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(column='bmi', min_value=1, max_value=100))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeBetween(column='length_of_stay', min_value=1))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(column='readmitted_30_days', value_set=['Yes','No']))
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(column='discharge_destination', value_set=['Home','Rehab','Nursing_Facility']))
    # Проверка связи с календарём (разрешённые даты представлены строками)
    copy = df.copy()
    copy['admission_date'] = pd.to_datetime(copy['admission_date'], errors='coerce').dt.strftime('%Y-%m-%d')
    allowed = calendar_data()['day'].iloc[:DAYS].dt.strftime('%Y-%m-%d').tolist()
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeInSet(column='admission_date', value_set=allowed))
    # Сохраняем набор проверок в контексте
    context.suites.add(suite)
    definition = context.validation_definitions.add(gx.ValidationDefinition(name='hospital_validation', data=batch, suite=suite))
    # Запускаем проверки и получаем фактический результат
    result = definition.run(batch_parameters={'dataframe': copy})
    data = result.to_json_dict()
    # Выбираем из отчёта понятные нам поля
    rows = []
    for item in data['results']:
        cfg = item['expectation_config']
        rows.append({'test': cfg.get('type', cfg.get('expectation_type', '')), 'column': cfg.get('kwargs', {}).get('column', ''),
                     'success': item['success'], 'unexpected_count': item.get('result', {}).get('unexpected_count')})
    table = pd.DataFrame(rows)
    # Сохраняем результаты в JSON и в HTML для отчёта
    report = Path(report)
    report.parent.mkdir(parents=True, exist_ok=True)
    report.with_suffix('.json').write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
    report.with_suffix('.html').write_text('<html><meta charset="utf-8"><h1>Great Expectations — результаты проверок</h1>' + table.to_html(index=False) + '</html>', encoding='utf-8')
    return table, bool(result.success)
def dbt_command(db, args, folder=None):
    folder = Path(folder or ROOT / 'dbt').resolve()
    # Передаём dbt путь к нашей базе, не меняя profiles.yml каждый раз
    env = os.environ.copy()
    env['LAB03_DB'] = str(Path(db).resolve())
    env['DBT_SEND_ANONYMOUS_USAGE_STATS'] = 'false'
    # Собираем команду для запуска dbt
    command = ['dbt'] + args + ['--project-dir', str(folder), '--profiles-dir', str(folder)]
    result = subprocess.run(command, env=env, capture_output=True, text=True)
    print(result.stdout[-12000:])
    # Если dbt завершился с ошибкой, передаём её Prefect
    if result.returncode:
        raise RuntimeError(result.stderr + '\n' + result.stdout[-3000:])
    return result
def fail_once(stage, fault):
    # Prefect сам повторяет задачу; искусственный сбой только при первой попытке
    count = get_run_context().task_run.run_count
    if stage == fault and count == 1:
        raise RuntimeError('Тестовый сбой: ' + stage)
    return count
@task(name='Извлечение', retries=3, retry_delay_seconds=[1, 2, 4], cache_policy=NO_CACHE)
def extract_task(path, fault):
    attempt = fail_once('extract', fault)
    df = pd.read_csv(path)
    get_run_logger().info(f'Извлечение: {len(df)} строк, попытка {attempt}')
    return df, attempt
@task(name='Валидация и DLQ', retries=3, retry_delay_seconds=[1, 2, 4], cache_policy=NO_CACHE)
def validate_task(df, db, reports, fault):
    attempt = fail_once('validate', fault)
    # Сначала проверяем состав столбцов
    try:
        normalized, warnings = normalize_schema(df)
    except ValueError as error:
        Path(reports, 'schema_rejected.json').write_text(json.dumps({'error': str(error), 'columns': list(df.columns), 'rows': len(df)}, ensure_ascii=False), encoding='utf-8')
        raise
    # Все изменения схемы записываем в журнал
    for message in warnings:
        get_run_logger().warning(message)
    # Сначала проверяем входные данные, затем выделяем пригодные строки
    raw_tests, raw_ok = gx_checks(cast_data(normalized), Path(reports) / 'gx_input')
    # Отдельно выделяем пригодные и ошибочные строки
    good, bad, duplicates = split_rows(normalized)
    add_dlq(db, bad)
    if len(bad):
        get_run_logger().warning(f'ALERT: отклонено {len(bad)} строк; всего в DLQ {get_dlq_count(db)}')
    # Если загружать нечего, останавливаем задачу
    if good.empty:
        raise ValueError('Нет пригодных записей')
    clean_tests, clean_ok = gx_checks(good, Path(reports) / 'gx_clean')
    if not clean_ok:
        raise ValueError('Проверки перед загрузкой не пройдены')
    get_run_logger().info(f'Принято {len(good)}, отклонено {len(bad)}, дублей {duplicates}')
    # Доля принятых записей от всех входных, включая дубли
    quality = 100 * len(good) / len(normalized)
    stats = {'input': len(normalized), 'accepted': len(good), 'rejected': len(bad),
             'duplicates': duplicates, 'quality': quality, 'gx_input_ok': raw_ok,
             'gx_clean_ok': clean_ok, 'schema_warnings': warnings, 'validate_attempt': attempt}
    return good, stats
@task(name='UPSERT', retries=3, retry_delay_seconds=[1, 2, 4], cache_policy=NO_CACHE)
def load_task(good, db, fault):
    attempt = get_run_context().task_run.run_count
    # Передаём корректные записи в уже проверенную функцию UPSERT.
    count = upsert(db, good, fail=(fault == 'load' and attempt == 1))
    get_run_logger().info(f'В хранилище {count} строк, попытка {attempt}')
    return count, attempt
@task(name='dbt build', retries=3, retry_delay_seconds=[1, 2, 4], cache_policy=NO_CACHE)
def transform_task(db, reports, fault):
    attempt = fail_once('transform', fault)
    # Строим SQL-модели и запускаем тесты dbt
    dbt_command(db, ['build'])
    # Читаем отчёт dbt, чтобы показать результаты всех моделей и тестов
    result = json.loads((ROOT / 'dbt/target/run_results.json').read_text())
    summary = pd.DataFrame([{'node': r['unique_id'], 'status': r['status'], 'seconds': r.get('execution_time')} for r in result['results']])
    summary.to_csv(Path(reports) / 'dbt_results.csv', index=False)
    # Проверка после трансформации: сравниваем количество записей и проверяем факты
    facts = get_table(db, 'analytics.fact_admissions')
    if len(facts) != get_row_count(db):
        raise ValueError('При трансформации потеряны строки')
    # Дополнительно проверяем полученную таблицу с помощью GX
    context = gx.get_context(mode='ephemeral')
    asset = context.data_sources.add_pandas(name='post').add_dataframe_asset(name='facts')
    batch = asset.add_batch_definition_whole_dataframe('all').get_batch(batch_parameters={'dataframe': facts})
    checks = [gx.expectations.ExpectColumnValuesToBeUnique(column='idempotency_key'),
              gx.expectations.ExpectColumnValuesToNotBeNull(column='admission_date'),
              gx.expectations.ExpectColumnValuesToBeInSet(column='readmitted_flag', value_set=[0, 1])]
    # Выполняем проверки по очереди и сохраняем результаты
    results = []
    for check in checks:
        response = batch.validate(check)
        results.append({'test': type(check).__name__, 'success': bool(response.success)})
    post = pd.DataFrame(results)
    post.to_html(Path(reports) / 'gx_after_dbt.html', index=False)
    if not post['success'].all():
        raise ValueError('Проверки после dbt не пройдены')
    return attempt
@task(name='Сводка по месту выписки', cache_policy=NO_CACHE)
def destination_summary(facts, destination):
    part = facts[facts['discharge_destination'] == destination]
    return {'destination': destination, 'records': len(part),
            'avg_stay': part['length_of_stay'].mean()}


@flow(name='Проверка аналитических разрезов')
def destination_subflow(db, reports):
    # Количество задач зависит от реально найденных категорий
    facts = get_table(db, 'analytics.fact_admissions')
    summary = []
    for destination in sorted(facts['discharge_destination'].unique()):
        summary.append(destination_summary(facts, destination))
    table = pd.DataFrame(summary)
    assert table['records'].sum() == len(facts)
    table.to_csv(Path(reports) / 'destinations.csv', index=False)
def forecast(db):
    # Получаем дневную витрину из DuckDB
    daily = get_table(db, 'analytics.daily_demand')
    daily['day'] = pd.to_datetime(daily['day'])
    # Выбираем семь дат после последней даты истории
    future = calendar_data()
    future = future[future['day'] > daily['day'].max()].head(7).copy()
    # Среднее число поступлений в дни того же типа; если нет аналогов — общее среднее
    # Для каждого дня ищем похожие дни в условной истории
    predictions = []
    for _, row in future.iterrows():
        same = daily[(daily['weekday'] == row['weekday']) & (daily['is_holiday'] == row['is_holiday'])]
        # Если сочетание дня недели и праздника не найдено, используем менее строгий отбор
        if same.empty:
            same = daily[daily['weekday'] == row['weekday']]
        if same.empty:
            same = daily
        predictions.append(round(same['admissions'].mean(), 2))
    future['forecast_admissions'] = predictions
    return future
@task(name='Прогноз и публикация', retries=3, retry_delay_seconds=[1, 2, 4], cache_policy=NO_CACHE)
def publish_task(db, output, fault):
    attempt = fail_once('publish', fault)
    # Сначала строим и проверяем новый прогноз
    result = forecast(db)
    if len(result) != 7 or result['forecast_admissions'].isna().any():
        raise ValueError('Прогноз не прошёл smoke test')
    # Сначала временный файл, затем атомарная замена предыдущего результата
    output = Path(output)
    # Пишем во временный файл, чтобы не повредить предыдущий прогноз
    temp = output.with_suffix('.tmp')
    result.to_csv(temp, index=False)
    temp.replace(output)
    get_run_logger().info(f'Прогноз опубликован: {len(result)} дней')
    return attempt
@flow(name='Hospital ELT', log_prints=True)
def run_pipeline(path, db, reports, fault=''):
    # Подготавливаем каталог отчётов и базу
    reports = Path(reports)
    reports.mkdir(parents=True, exist_ok=True)
    db = Path(db)
    init_db(db)
    # Запоминаем время начала обработки
    started = time.perf_counter()
    output = reports / 'forecast.csv'
    stats = {'status': 'failed', 'fault': fault}
    stage = 'extract'
    try:
        # Извлекаем данные
        raw, extract_attempt = extract_task(str(path), fault)
        stage = 'validate'
        # Проверяем данные и выделяем корректные строки
        good, stats = validate_task(raw, db, reports, fault)
        stats['extract_attempt'] = extract_attempt
        stats['fault'] = fault
        stage = 'load'
        # Загружаем данные в DuckDB
        stats['stored'], stats['load_attempt'] = load_task(good, db, fault)
        stage = 'transform'
        # Строим витрины и проверяем их
        stats['transform_attempt'] = transform_task(db, reports, fault)
        stage = 'destination_summary'
        # Отдельно формируем сводку по категориям
        destination_subflow(db, reports)
        stage = 'publish'
        # Публикуем результат только после успешных предыдущих задач
        stats['publish_attempt'] = publish_task(db, output, fault)
        stats['status'] = 'published'
        return stats
    except Exception as error:
        # Если есть предыдущий прогноз, оставляем его
        stats['status'] = 'fallback' if output.exists() else 'failed'
        stats['error'] = str(error)
        get_run_logger().error(f'ALERT: {stage}: {error}. Статус: {stats["status"]}')
        if stats['status'] == 'failed':
            raise
        # Не перезаписываем последний успешно опубликованный прогноз
        return stats
    # Метрики записываем независимо от того, чем закончился запуск
    finally:
        stats['duration'] = time.perf_counter() - started
        stats['dlq_count'] = get_dlq_count(db)
        stats['rows_per_sec'] = stats.get('accepted', 0) / max(stats['duration'], 1e-9)
        # Для демонстрации контролируем длительность, а не фактическую готовность к 08:00
        stats['duration_limit_sec'] = 300
        stats['duration_alert'] = stats['duration'] > 300
        if stats['duration_alert']:
            get_run_logger().warning('ALERT: длительность превысила учебный лимит 300 секунд')
        with (reports / 'runs.jsonl').open('a', encoding='utf-8') as f:
            f.write(json.dumps(stats, ensure_ascii=False, default=str) + '\n')
def test_fixture(path):
    # Маленький искусственный набор для CI, не исходный датасет
    rows = []
    for i in range(1, 181):
        rows.append([i, 30 + i % 50, 'Female' if i % 2 else 'Male', '120/80',
                     180 + i % 30, 22.0 + i % 10, 'No', 'No', i % 5, 1 + i % 7,
                     ['Home','Rehab','Nursing_Facility'][i % 3], 'Yes' if i % 5 == 0 else 'No'])
    df = pd.DataFrame(rows, columns=COLUMNS)
    df.to_csv(path, index=False)
    return prepare_input(path)
