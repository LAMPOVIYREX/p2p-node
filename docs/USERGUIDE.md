# Руководство по запуску оверлейной сети

## Приёмочная серия

Нужны Linux, Go 1.26, Python 3.9 или новее и свободные TCP-порты 9101–9121 на localhost. Для графиков нужен Matplotlib. Команды выполняются из корня репозитория.

```bash
mkdir -p bin results
go build -o bin/node ./cmd/node
go test -race -count=1 ./...
go vet ./...
RUN="results/acceptance-$(date +%Y%m%d-%H%M%S)"
python3 scripts/experiment.py "$RUN"
MPLCONFIGDIR="$PWD/results/matplotlib" python3 scripts/summarize_coursework.py "$RUN/report" "$RUN"
```

Код возврата 0 означает, что автоматические критерии сценария выполнены во всех запусках. Сценарий останавливает только созданные им процессы. Каталог нового эксперимента должен отсутствовать до запуска. В нём сохраняются:

- `manifest.json` с параметрами, идентификатором исходного дерева и SHA-256 бинарника.
- `events.jsonl` с запросами, ответами, таймингами и моментами отказов.
- `tables.json`, `buckets.json` и `summary.json` со снимками, заполнением корзин и результатом проверок.
- `configs/`, `logs/` и `state/` с конфигурациями, журналами и локальным состоянием. В `state/` находятся секретные ключи и полученные файлы. Публикуются только артефакты без каталога состояния.

Для короткого прогона можно задать `--topologies star --repeats 1`. Для сравнения стратегий на тех же идентичностях:

```bash
COMPARE="results/random-$(date +%Y%m%d-%H%M%S)"
python3 scripts/experiment.py "$COMPARE" --topologies star --relay-selection random --identity-source "$RUN"
MPLCONFIGDIR="$PWD/results/matplotlib" python3 scripts/summarize_coursework.py "$RUN/comparison" "$RUN" "$COMPARE"
```

## Управление отдельным узлом

Стандартный режим запускает демон и пишет журнал в stderr. В режиме `--experiment-stdio` узел также принимает по одному JSON-запросу на строку из stdin и выдаёт ответ в stdout. Первый ответ содержит снимок таблицы и собственный `self_id`. Закрытие stdin останавливает узел. Этот режим предназначен для локального управления дочерним процессом. Он не открывает дополнительный сетевой интерфейс управления.

```bash
bash scripts/gen_configs.sh star results/manual
./bin/node --config results/manual/configs/node-01.yaml --experiment-stdio
```

Поднимите остальные процессы в отдельном терминале с их конфигурациями, начиная с узла 02. Первой строкой выводится полный NodeID. Для отправки получатель сначала публикует свою запись командой `{"operation":"put"}`. У отправителя укажите этот NodeID в поле `target`.

| Операция | Поля | Результат |
|---|---|---|
| `table` | — | Снимок таблицы |
| `lookup` | `target` | Ответ цели, RPC, итерации и ответившие узлы |
| `put`, `get` | `alias` | Запись DHT. Пустой псевдоним у `put` публикует запись по NodeID |
| `build`, `routes` | `target` | Построение и просмотр активных маршрутов |
| `send` | `target`, `message` | ID сообщения, маршрут и время до ACK |
| `file` | `target`, `path` | ID передачи, размер и время до финального ACK |
| `incoming`, `profiles` | — | История и статистика ретрансляторов |

Полученный файл появляется в `received/` каталога состояния получателя. Имя на диске состоит из UUID передачи и исходного имени. Максимальный размер файла 8 МиБ.

## Захват трафика и задержки в изолированном стенде

Для захвата требуются `CAP_NET_RAW` и, если интерфейс открывается с дополнительными привилегиями, `CAP_NET_ADMIN`. Для изменения qdisc и правил nftables требуется `CAP_NET_ADMIN` в отдельном сетевом пространстве. На машине, где разрешены непривилегированные пользовательские пространства имён, из корня проекта можно выполнить:

```bash
unshare --user --map-root-user --net bash
ip link set lo up
mkdir -p results/underlay
tcpdump -i lo -nn -s 0 -w results/underlay/control.pcap 'tcp portrange 9101-9121' &
CAPTURE_PID=$!
python3 scripts/experiment.py results/underlay/baseline --topologies star
kill -INT "$CAPTURE_PID"
wait "$CAPTURE_PID"
tc qdisc add dev lo root netem delay 10ms loss 1%
python3 scripts/experiment.py results/underlay/netem --topologies star --identity-source results/underlay/baseline
tc qdisc del dev lo root
```

Команды `ip` и `tc` относятся к изолированному namespace. Для эксперимента с ограниченной IP-достижимостью нужен отдельный запуск с правилами фильтрации и сохранённой проверкой разрешённых и запрещённых TCP-пар. Loopback-сценарий выше даёт контролируемую деградацию задержки и потерь. В текущей песочнице `unshare --user --map-root-user --net true` и открытие сырого пакетного сокета вернули `Operation not permitted`. Если эта ошибка повторяется на целевой машине, администратор должен предоставить отдельный namespace с указанными полномочиями либо подготовить изолированный стенд сам.

В отдельном повторе внутри того же изолированного namespace можно ограничить входящие соединения к узлу 21. Это отдельное условие эксперимента, поэтому сначала удалите qdisc с netem. Зафиксируйте отказы TCP-пар и сравните доли успешных поисков по тем же контрольным целям.

```bash
nft add table inet coursework
nft 'add chain inet coursework output { type filter hook output priority 0; policy accept; }'
nft add rule inet coursework output ip daddr 127.0.0.1 tcp dport 9121 counter reject with tcp reset
python3 scripts/experiment.py results/underlay/limited --topologies star --identity-source results/underlay/baseline &
RUN_PID=$!
# Пока стенд активен, тесты достижимости должны дать разные результаты.
nc -vz -w 1 127.0.0.1 9101
nc -vz -w 1 127.0.0.1 9121
wait "$RUN_PID"
nft list table inet coursework > results/underlay/limited-nft.txt
nft delete table inet coursework
```

Завершение ограниченного прогона с кодом 1 сохраняет эксперимент как
не прошедший исходный критерий. Для захваченного pcap проверьте, что
контрольная строка из события `send` отсутствует в содержимом пакетов.
Например, `LC_ALL=C grep -aF 'warm-1-13' results/underlay/control.pcap`
должен завершиться с кодом 1 при наличии соответствующего подтверждения
доставки в журнале.

## Воспроизводимый стенд с двумя namespaces

Этот сценарий заменяет ручной эксперимент выше при доступности
непривилегированных пользовательских namespaces. Ему нужны
`unshare`, `nsenter`, `ip`, `nft`, `tc`, `ping` и `tcpdump`.
Запустите из корня проекта:

```bash
mkdir -p results
go build -o bin/node ./cmd/node
unshare -Urn bash scripts/isolated_experiment.sh \
  "results/isolated-$(date +%Y%m%d-%H%M%S)" bin/node
```

Скрипт создаёт две группы узлов, veth и мост внутри нового namespace.
В каталоге результатов остаются pcap, подтверждение доступной и
недоступной пары, счётчики nft и qdisc и код каждого подпрогона.
При коде 1 изучите `summary.json`: данные такого прогона сохраняются.
Скрипт очищает мост и дочерние пространства при выходе. `tcpdump -Z root`
использует отображённый UID внутри нового пользовательского пространства.

`traffic.json` относится к уровню успешно отправленных защищённых
записей. Подсчитаны байты кадров на каждом переходе, включая
56 байт совокупного обрамления. `TUNNEL_DATA` учитывается как трафик
данных, остальные типы — как служебные. Захват показывает объём TCP payload
на интерфейсе `cw0`, вместе с повторными TCP-передачами, видимыми на нём.

## Параметры полного профиля

Нулевое или опущенное значение использует значение по умолчанию.
`node_id_bits` для версии 1 фиксировано на 256. В таблице указаны
параметры, дополняющие адреса, TCP-тайм-ауты и k-bucket из примеров YAML.

| Поле YAML | По умолчанию | Назначение |
|---|---:|---|
| `replication_factor` | 3 | Верхний предел числа удалённых держателей |
| `record_ttl_ms`, `republish_interval_ms` | 300000, 120000 | TTL записи и период проверки владельцем |
| `refresh_interval_ms` | 60000 | Период проверки очередного XOR-диапазона |
| `tunnel_ttl_ms`, `tunnel_hop_limit` | 300000, 32 | Максимальное время жизни и начальный hop-limit |
| `min_relays`, `max_relays` | 3, 5 | Нижняя и верхняя границы цепочки |
| `tunnel_pool_size` | 3 | Целевой размер пула |
| `tunnel_health_interval_ms`, `relay_failure_threshold` | 2000, 1 | Период контроля и порог последовательных неуспешных проб |
| `max_frame_payload`, `max_file_bytes` | 65536, 8388608 | Лимиты кадра и файлового содержимого |
| `file_block_bytes`, `file_timeout_ms` | 24576, 120000 | Размер блока и тайм-аут незавершённого приёма |

Для файлов согласуйте размер блока на обоих концах. Задайте `k`
не меньше `replication_factor`, период republish не больше половины
TTL записи, а hop-limit больше максимального числа ретрансляторов.
Вывод `traffic.json` включает фактические байты AKE, внутренние
заголовки и обрамление защищённых записей. TCP/IP и повторные передачи
TCP измеряются отдельно, если это позволяет выбранный захват.

## Четыре серии netem

Соберите бинарник в проекте. Укажите новый каталог результатов.

```bash
go build -buildvcs=false -o bin/node ./cmd/node
unshare -Urn bash scripts/run_netem_series.sh results/netem-final bin/node baseline delay loss combined full
python3 scripts/summarize_netem.py results/netem-final-report results/netem-final
```

Каждый из четырёх режимов выполняет пять запусков с отдельным сетевым
пространством на режим. Для точного парного сопоставления режимы
используют одни и те же ранее созданные идентичности из
`results/coursework-delivery/`. Если этого каталога нет, сначала
проведите основной запуск по командам в начале руководства, указав
`results/coursework-delivery` как его новый каталог. Локальные ключи
из мер безопасности находятся только в `state/` каждого прогона.
Режим `full` дополнительно сохраняет pcap и проверяет две IP-пары.
