# Лабораторная работа № 3. Промышленные ETL/ELT-пайплайны

Вариант 6 — Hospital Readmissions. Сценарий 4: ежедневный прогноз спроса на 7 дней, адаптированный к числу госпитализаций. Исходный CSV из ЛР-1 ([hospital_readmissions_30k.csv](https://www.kaggle.com/datasets/siddharth0935/hospital-readmission-predictionsynthetic-dataset)) не содержит дат, поэтому календарь поступлений в эксперименте условный. Прогноз не предназначен для медицинских решений.

## Запуск
Открыть `BigData_Lab03_V6_пошагово.ipynb` в Google Colab, выбрать CPU, выполнить ячейки последовательно, загрузить CSV из ЛР-1. Блокнот создаёт вспомогательные файлы, DuckDB, отчёты GX, dbt и архив для репозитория. При установке зависимостей рекомендуется Python 3.12. Не загружать исходные данные и базы в GitHub.

## GitHub
Распаковать архив с кодом в корень BigData-Labs, чтобы `Lab03/` и `.github/workflows/lab03.yml` находились рядом с `Lab01/` и `Lab02/`. Сохранить выполненный блокнот в `Lab03/`. В Git Bash: `git checkout -b lab03`, `git add Lab03 .github/workflows/lab03.yml`, `git commit -m "Lab03"`, `git push -u origin lab03`. Создать PR, проверить Actions, затем выполнить merge после ревью (если есть рецензент). CI использует собственную маленькую синтетику, а не файл с реальными результатами. Job release-demo имитирует публикацию, canary и откат файла; реального production нет. Скриншоты Actions и UI получить после фактического запуска.

## Что проверяем
UPSERT, повторная загрузка, восстановление из Parquet-снимка (учебный аналог time travel), DLQ, совместимость схем, Prefect retries, GX до и после трансформации, dbt build, отчётность, учебный деплой. Результаты экспериментов формируются при выполнении ноутбука. Время Colab не гарантирует готовность ежедневного прогноза к 08:00. Реальная эксплуатация, UI и автоматическое расписание требуют отдельной среды.

## Документация
- https://duckdb.org/docs/stable/sql/statements/insert.html
- https://docs.prefect.io/v3/how-to-guides/workflows/retries
- https://docs.greatexpectations.io/docs/core/
- https://github.com/duckdb/dbt-duckdb
- https://docs.getdbt.com/reference/commands/build
- https://github.com/vacanza/holidays

## Результаты текущего запуска
- Идемпотентность: True
- DLQ: 3
- Качество: 99.9867%
- Длительность тестового запуска с ошибками: 11.48 с
