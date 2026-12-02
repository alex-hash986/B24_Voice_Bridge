# Демо b24-voice-bridge


| Кадр | Команда PowerShell | Что показать |
| --- | --- | --- |
| Входящий звонок | `uv run --no-sync b24-voice-bridge inbound-mock` | Запрос обратного звонка попадает в `callback_queue`. При ошибке диалога с `unavailable` звонок передаётся оператору с причиной `processing_error`. Этот же код даёт явный fallback, поэтому в агрегате их два. |
| Исходящий недозвон | `uv run --no-sync b24-voice-bridge outbound-mock` | Пять звонков ставятся в очередь. Один заканчивается с `no_answer`. Мок сохраняет следующий шаг `review_retry` и код уведомления `responsible_no_answer`; фактического повторного звонка нет. |
| Повтор обновления карточки | `uv run --no-sync b24-voice-bridge postcall-mock` | Первый проход сохраняет локальные проекции для входящего звонка и недозвона. Повтор после открытия того же SQLite-файла даёт два `duplicate`. Число мутаций остаётся равным двум. У недозвона есть CRM-итог, а отсутствие транскрипта отмечено `processing.failed`. |

## Эталонный вывод

Базовая проверка `mock` сохранена в [00-mock.txt](assets/00-mock.txt). Для портфолио используются три сценария из таблицы.

```text
> uv run --no-sync b24-voice-bridge mock
{"accepted": 13, "duplicate": 1}

> uv run --no-sync b24-voice-bridge inbound-mock
{"reasons": {"processing_error": 2, "request_callback": 1, "requested": 1, "timeout": 1, "unknown_intent": 2}, "receipts": {"accepted": 28, "duplicate": 14}, "routes": {"callback_queue": 1, "operator": 6}}

> uv run --no-sync b24-voice-bridge outbound-mock
{"outcomes": {"confirmed": 1, "declined": 1, "gateway_error": 1, "no_answer": 1, "rescheduled": 1, "timeout": 1}, "queued": 5, "receipts": {"accepted": 11, "conflict": 5, "duplicate": 17, "ineligible": 1}}

> uv run --no-sync b24-voice-bridge postcall-mock
{"applied": 2, "duplicate": 2, "mutations": 2, "processing.failed": 1, "summary.ready": 1, "transcript.ready": 1}
```

## Подготовка кадров


| Кадр | PNG | Обезличенный вывод |
| --- | --- | --- |

## Офлайн E2E

```powershell
foreach ($mode in 'happy_path', 'duplicate', 'failure_and_recovery', 'notification_recovery') {
    foreach ($direction in 'inbound', 'outbound') {
        uv run --no-sync b24-voice-bridge e2e --mode $mode --direction $direction
        if ($LASTEXITCODE -ne 0) { throw "E2E failed: $mode / $direction" }
    }
}
```

| Режим | Поля CRM и таймлайн | Итог в `trace` |
| --- | --- | --- |
| `happy_path` | `first=applied`, оба эффекта сразу `remote` | `applied` |
| `duplicate` | `first=applied`, `reopened=duplicate`, 0 запросов CRM после открытия SQLite | `applied → duplicate → duplicate` |
| `failure_and_recovery` | `first=failed`, начальное состояние `remote/pending`. Одно чтение подтверждает комментарий, `reopened=applied` | `pending → applied` |
| `notification_recovery` | `first=applied`, `reopened=duplicate`, 0 запросов CRM после открытия SQLite. Квитанция уведомления сверяется по ключу и хешу | `pending → applied` |

Во всех восьми прогонах получены `final_sqlite=["remote","remote"]`, `field_mutations=1`, `comments=1`, `notifications=1`. Ручную сверку уведомления через `IntegrationStore.reconcile` и порядок терминальных событий проверяют [локальные тесты](../README.md#ручная-сверка-уведомления).

## Живая проверка на тестовом портале Битрикс24


Сценарий читает вебхук и идентификаторы области из корневого `.env`. URL проверяется на HTTPS, согласованный хост и завершающий `/`. Журнал прогона хранится в `$env:LOCALAPPDATA/b24-voice-bridge/qa-portal-deal-31.sqlite3`.

| Поле в журнале и подпись в CRM | API-код сделки |
| --- | --- |
| `UF_CRM_VB_CALL_ID` | `UF_CRM_1796116222` |
| `UF_CRM_VB_OUTCOME` | `UF_CRM_1796116235` |
| `UF_CRM_VB_SUMMARY` | `UF_CRM_1796116249` |

Историческая команда этапа 06 из корня проекта в PowerShell с подготовленным окружением Python 3.11. Она обращается к живому REST и может изменить карточку.

```powershell
Write-Output "qa_exit=$LASTEXITCODE"
```

Обезличенный вывод успешного живого прогона:

```text
config: approved_https_host=yes trailing_slash=yes scope=valid sqlite=localappdata_file
crm.item.fields: ok
crm_scope: confirmed_by_fields
UF_CRM_1796116222 string: True read_only: False immutable: False multiple: False min_length: 0 max_length: 0
UF_CRM_1796116235 string: True read_only: False immutable: False multiple: False min_length: 0 max_length: 0
UF_CRM_1796116249 string: True read_only: False immutable: False multiple: False min_length: 0 max_length: 0
sqlite_initial: absent
crm.item.fields: ok
sqlite_before_send: pending
crm.item.update: ok
result.item_object: True integer_id_31: True three_values_match: True
write: applied sqlite_after: remote
retry: duplicate new_rest_requests: 0
qa_exit=0
```

При `useOriginalUfNames=Y` портал вернул объект `result.item` с целочисленным `id=31` и тремя строковыми значениями под фактическими API-кодами. Нули в метаданных означают отсутствие положительных границ длины в разобранных настройках. Повтор выполнен с тем же ключом после открытия того же файла SQLite. Сверка `pending` не потребовалась. Для прогона с неподтверждённым ответом действует [процедура сверки](../README.md#сверка-записей-в-pending).

### Финальный кадр CRM
