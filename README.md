# ДЗ-1 · Иностранные материнские компании российских юрлиц по данным GLEIF

**[ДЗ‑2 · Airflow, dbt и история изменений тех же связей](hw_2/README.md)**. В папке второй работы находятся отдельный Docker Compose, входные пакеты и результаты запусков.

Какие зарубежные организации напрямую включают российское юрлицо в свою консолидированную финансовую отчётность? Ноутбук получает записи об этих связях из открытого REST API GLEIF, проверяет их и загружает в PostgreSQL. В снимке от **29 ноября 2026 года, 08:00 UTC** найдено **37 связей** с **35 иностранными материнскими организациями из 17 юрисдикций**. У каждой строки есть ссылка на запись реестра, дата её обновления и уровень подтверждения сведений. [Ноутбук с результатами](notebooks/etl.ipynb)

## Источник и отбор

GLEIF ведёт глобальный реестр идентификаторов юридических лиц (LEI). Публичный API возвращает юридические наименования, юрисдикции и записи о консолидации финансовой отчётности. Отношение `IS_DIRECTLY_CONSOLIDATED_BY` указывает на ближайшую материнскую организацию, которая полностью консолидирует отчётность дочерней. Для определения доли владения, конечного бенефициара или текущих коммерческих операций потребовались бы дополнительные источники. [Описание API](https://www.gleif.org/en/lei-data/gleif-api) · [Определение связей Level 2](https://www.gleif.org/en/lei-data/access-and-use-lei-data/level-2-data-who-owns-whom)

| Шаг | Как отбираются строки | Результат в снимке |
|---|---|---|
| Российские юрлица | Юрисдикция `RU`, статус организации `ACTIVE`, статус регистрации её LEI `ISSUED`. Запрос с `include=direct-parent` и сортировкой по LEI | 460 записей, 5 страниц по 100, на последней 60 |
| Прямые материнские организации | В ответе указана ссылка на карточку материнской организации с собственным LEI | 90 российских юрлиц, 73 разных материнских организации, включая российские |
| Трансграничные связи | Обе стороны категории `GENERAL`. Материнская организация активна, код страны её юрисдикции отличается от `RU`. Направление связи совпадает с LEI участников, статус связи `ACTIVE`, статус её публикации `PUBLISHED` | 37 российских юрлиц, 35 иностранных материнских организаций |

Статус регистрации LEI `ISSUED` требуется у российской стороны. Для иностранной стороны проверяется статус самого юрлица. Поэтому в выборку могут попасть материнские организации с просроченным продлением LEI (`LAPSED`). Охват зависит от наличия LEI и раскрытой связи в реестре. Отсутствие записи у компании само по себе ничего не говорит о её связях с Россией. [Первая страница исходной выборки](https://api.gleif.org/api/v1/lei-records?filter%5Bentity.jurisdiction%5D=RU&filter%5Bentity.status%5D=ACTIVE&filter%5Bregistration.status%5D=ISSUED&include=direct-parent&sort=lei&page%5Bsize%5D=100&page%5Bnumber%5D=1)

### Пример из API

Французская **BNP PARIBAS** указана как прямая консолидирующая материнская организация российского АО «БНП ПАРИБА Банк». Во фрагменте фактического JSON-ответа `startNode` обозначает российскую сторону, `endNode` — французскую. В записи приведена ссылка на годовой финансовый отчёт материнской компании. [Запись о связи](https://api.gleif.org/api/v1/lei-records/25340045EEL351X3W326/direct-parent-relationship) · [Финансовый отчёт BNP Paribas](https://invest.bnpparibas/en/document/universal-registration-document-annual-financial-report-2024-pdf)

```json
{
  "data": {
    "type": "relationship-records",
    "attributes": {
      "relationship": {
        "startNode": {"id": "25340045EEL351X3W326", "type": "LEI"},
        "endNode": {"id": "R0MUWSFPU8MPRO8K5P83", "type": "LEI"},
        "type": "IS_DIRECTLY_CONSOLIDATED_BY",
        "status": "ACTIVE"
      },
      "registration": {
        "lastUpdateDate": "2025-12-18T08:17:53Z",
        "status": "PUBLISHED",
        "corroborationLevel": "FULLY_CORROBORATED"
      }
    }
  }
}
```

Уровень подтверждения относится к конкретной записи о связи. В этом снимке 17 записей с уровнем `FULLY_CORROBORATED`, 6 — `PARTIALLY_CORROBORATED`, 14 — `ENTITY_SUPPLIED_ONLY`. В последнюю группу входят сведения, предоставленные самой организацией.

## Схема данных

Одна строка `registry.foreign_parents` описывает прямую материнскую организацию одного российского юрлица на момент снимка. Первичный ключ — `russian_lei`. Один и тот же `foreign_lei` может встречаться у нескольких российских компаний. Все столбцы обязательны. В таблице ниже пути «Связь» начинаются внутри `data.attributes` ответа о связи, пути «Юрлицо» — внутри объекта соответствующей карточки `lei-records`. [SQL-схема](init/init.sql)

| Поле API и источник | Тип JSON | Поле PostgreSQL | Тип PostgreSQL |
|---|---|---|---|
| Юрлицо, материнская сторона · `id`, совпадает с `relationship.endNode.id` | строка | `foreign_lei` | `text` |
| Юрлицо, материнская сторона · `attributes.entity.legalName.name` | строка | `foreign_name` | `text` |
| Юрлицо, материнская сторона · `attributes.entity.jurisdiction` | строка, например `FR` или `US-DE` | `foreign_jurisdiction` | `text` |
| Юрлицо, российская сторона · `id`, совпадает с `relationship.startNode.id` | строка | `russian_lei` | `text PRIMARY KEY` |
| Юрлицо, российская сторона · `attributes.entity.legalName.name` | строка | `russian_name` | `text` |
| Связь · `relationship.type` | строка | `relationship_type` | `text` |
| Связь · `relationship.status` | строка | `relationship_status` | `text` |
| Связь · `registration.status` | строка | `registration_status` | `text` |
| Юрлицо, российская сторона · `relationships.direct-parent.links.relationship-record` | строка, URL | `evidence_url` | `text` |
| Связь · `registration.lastUpdateDate` | строка с датой, временем и часовым поясом | `last_update` | `timestamptz` |
| Связь · `registration.corroborationLevel` | строка | `corroboration_level` | `text` |

## Как устроена загрузка

```mermaid
flowchart LR
    A["GLEIF API: российские юрлица"] --> B["Карточки материнских организаций"]
    B --> C["Проверка связей по LEI обеих сторон"]
    C --> D["PostgreSQL: registry.foreign_parents"]
    D --> E["SQL-проверка и выгрузка CSV"]
```

Ноутбук читает страницы до конца, запрашивает карточки материнских организаций пакетами по 30 LEI и отдельно получает запись о каждой отобранной связи. Он сравнивает дату публикации `meta.goldenCopy.publishDate` во всех ответах, контролирует число записей на страницах и проверяет дубликаты LEI. При временных ошибках HTTP клиент повторяет GET с задержкой. При смене снимка в процессе чтения загрузка прерывается до обращения к таблице.

После проверки всего набора PostgreSQL выполняет `TRUNCATE` и пакетный `INSERT` в одной транзакции. Это удаляет связи, которые исчезли из нового снимка. При ошибке записи база откатывает транзакцию целиком. Последняя ячейка повторно читает данные из PostgreSQL и создаёт локальный файл `data/foreign_parents.csv`.

## Запуск с нуля

Понадобятся Python 3.11, Docker с командой `docker compose` и доступ к `api.gleif.org`. Ключ API не требуется.

1. Склонируйте репозиторий. Если используете ZIP, распакуйте архив и откройте каталог с `docker-compose.yml`.

   ```sh
   git clone https://github.com/Roki112z/hse-de-hw1-gleif.git hw-1
   cd hw-1
   ```

2. Один раз создайте локальный `.env` из шаблона. Команда создаёт случайный пароль и сохраняет его в файле, который исключён из Git. Если `.env` уже настроен, переходите к запуску базы.

   ```sh
   python -c "from pathlib import Path; from secrets import token_hex; p=Path('.env.example'); open('.env','x',encoding='utf-8').write(p.read_text(encoding='utf-8').replace('GENERATE_LOCALLY',token_hex(24)))"
   ```

3. Запустите PostgreSQL. На чистом томе контейнер создаст базу `company_links` и исполнит `init/init.sql`. По умолчанию порт доступен на `127.0.0.1:55432`. Для другого свободного порта измените `POSTGRES_PORT` в `.env`.

   ```sh
   docker compose up -d --wait
   docker compose ps
   ```

   На Windows с уже настроенным дистрибутивом **HSE-DE-HW1** выполните в PowerShell из каталога проекта `wsl -d HSE-DE-HW1 --cd .`, затем в открытом терминале запустите две команды Docker выше. Оставьте этот терминал открытым и выполняйте ноутбук из второго окна PowerShell. PostgreSQL будет доступен из Windows через тот же адрес.

4. Установите зависимости и выполните все ячейки ноутбука. Для Windows PowerShell используйте команды ниже.

   ```powershell
   python -m venv .venv
   .\.venv\Scripts\python -m pip install -r requirements.txt
   .\.venv\Scripts\python -m jupyter nbconvert --execute --to notebook --inplace --ExecutePreprocessor.timeout=600 notebooks/etl.ipynb
   ```

   Для Linux и macOS используйте Python из каталога `bin`.

   ```sh
   python3.11 -m venv .venv
   .venv/bin/python -m pip install -r requirements.txt
   .venv/bin/python -m jupyter nbconvert --execute --to notebook --inplace --ExecutePreprocessor.timeout=600 notebooks/etl.ipynb
   ```

   Для интерактивного запуска откройте файл `notebooks/etl.ipynb` в JupyterLab и выполните **Run All Cells** с ядром созданного окружения.

5. Выполните SQL-проверку в терминале, где работает команда `docker compose`. Имя пользователя и базы совпадают с настройками в `.env.example`.

   ```sh
   docker compose exec -T db psql -U etl_user -d company_links -c "SELECT count(*) AS links, count(DISTINCT foreign_lei) AS parents, count(DISTINCT foreign_jurisdiction) AS jurisdictions FROM registry.foreign_parents;"
   ```

   Для проверки повторного запуска ещё раз выполните команду `nbconvert`, затем повторите SQL-запрос. Для остановки базы используйте `docker compose down`. Именованный том `pgdata` сохраняет данные между запусками.

## Проверка результата

Для снимка от 29.11.2026 запрос возвращает **37 / 35 / 17**. При повторной загрузке того же снимка в таблице остаётся 37 строк. Поскольку ноутбук обращается к действующему API, новая публикация GLEIF может изменить результат.

![Вывод SQL-проверки из ноутбука с числом связей, материнских организаций и юрисдикций.](docs/verification.png)

## Дальнейшее развитие

Для ответа на вопрос «когда у российского юрлица сменилась материнская компания?» можно добавить таблицу истории с датой публикации снимка и интервалом действия каждой версии строки. Текущая таблица тогда по-прежнему будет показывать последний снимок, а история позволит отличить смену материнской организации от исправления её имени в реестре.

