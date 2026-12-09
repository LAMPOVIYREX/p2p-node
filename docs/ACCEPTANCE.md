# Матрица приёмки продвинутого уровня

Сверено с ТЗ 2026, техническими требованиями этапов 1–2, чек-листом и замечаниями из `docs_do/`. Статусы относятся к указанному доказательству. Историческая серия и новая сборка учитываются отдельно.

Сохранённый комплект новой серии размещён в [паспорте эксперимента](experiments/final/README.md).

**Артефакты:** **T** — `results/coursework-v5/acceptance-tests.jsonl`, **L** — `results/coursework-v5/local/<схема>-<повтор>/` (events.jsonl, tables.json, traffic.json, manifest.json, summary.json), **I** — `results/coursework-v5/network/full/`, **H** — [архив предыдущей серии](experiments/coursework/README.md), **D** — документы в этой папке. «Частично» означает, что есть код или отдельная проверка и остаётся указанный критерий.

| ID и требование | Статус | Реализация | Проверка и артефакт | Остаток |
|---|---|---|---|---|
| E1-1 / ТЗ §§5–8, проект | Выполнено | `go.mod`, `protocol.EncodePayload`, `node.LoadConfig` | Записка, H/manifest | — |
| E1-2 / конфигурация транспорта | Выполнено | `Config`, `NewServer`, `NewPool` | T, L/configs | — |
| E1-3 / TCP | Выполнено | `Server.Serve`, `Pool.Get` | T/`TestT2_10_PingPong`, L | — |
| E1-4 / кадр | Выполнено | `transport.Encode`, `transport.Decode` | T/transport | — |
| E1-5 / потоковый декодер | Выполнено | `transport.Decode`, `io.ReadFull` | T/transport/frame_test.go | — |
| E1-6 / лимит и RPC | Выполнено | `Decode`, `rpc.Client.SendRequest` | T/transport и rpc | — |
| E1-7 / обработка ошибок | Частично | `Decode`, `Dispatcher.Dispatch`, `Node.handleIncomingConn` | T/transport, node и [пять повторов с незавершённым кадром](experiments/extra/checks.log) | 250/250 PING при зависшем соединении. Предел пропускной способности и массовая перегрузка не измерялись |
| E1-8 / сравнение кодеков | Выполнено | `scripts/measure_sizes`, `protocol.EncodePayload` | experiments/final/codec-sizes.md и OTCHET_FINAL.md | Объём сравнивается на трёх одинаковых payload |
| E2-1 / сохранение идентичности | Выполнено | `identity.LoadOrCreate` | T/identity, `TestE2_1_PeerRestart` | — |
| E2-2 / связь ключа и NodeID | Выполнено | `identity.DeriveNodeID`, `Contact.Validate` | T/identity, routing | — |
| E2-3 / XOR и размер bucket | Выполнено | `routing.Xor`, `Table.FindClosest`, `AddOrUpdate` | T/routing, testdata/xor_vectors.json, L/buckets.json | — |
| E2-4 / LRU | Выполнено | `Table.AddOrUpdate` | T/`TestT2_8_FullBucketAliveLRU`, `TestT2_9_FullBucketDeadLRU` | — |
| E2-5 / PING и FIND_NODE | Выполнено | `Node.HandlePing`, `HandleFindNode` | T/`TestT2_10_PingPong`, `TestT2_11_FindNodeSorting` | — |
| E2-6 / итеративный lookup | Выполнено | `Node.LookupNode`, `lookupConverged` | T/`TestT2_13_MultiHopLookup`, L/target_absent | — |
| E2-7 / bootstrap | Выполнено | `Node.Bootstrap`, `BootstrapPeers` | T/`TestT2_14_BootstrapDown`, L/after_seed | — |
| E2-8 / star и ring | Выполнено | `scripts/gen_configs.sh`, `experiment.run` | L/star и ring | — |
| E2-9 / расширенный пилот | Выполнено | `experiment.run`, `summarize_coursework.samples` | H/statistics.csv, L | — |
| E3-1 / формат записи | Выполнено | `dht.NodeRecord`, `canonicalBytes` | T/dht, PROTOCOL.md | — |
| E3-2 / валидация | Выполнено | `NodeRecord.Validate`, `Storage.Put` | T/dht | Лимиты на число и длину адресов, поля, порт и кадр. T/`TestRejectsSignedInvalidAddress` |
| E3-3 / RPC хранения | Выполнено | `HandleStore`, `HandleFindValue`, `GetRecord` | T/`TestT3_1_StoreFindValue`, L | — |
| E3-4 / три реплики | Выполнено в серии | `Node.PutRecord` | L/replicas, H | При недостатке доступных держателей реализация допускает меньше трёх |
| E3-5 / отказ держателя | Выполнено | `Node.GetRecord` | L/get после stop, разные читатели | — |
| E3-6 / TTL и откат | Выполнено | `Storage.Get`, `Storage.Put`, `cleanupExpired` | T/`TestStorageExpiry`, `TestStorageRejectRollback`, `TestStorageRejectsConflictingSequence` | — |
| E3-7 / republish | Выполнено | `Node.republishLoop`, `republishOwnedRecords` | T/`TestOwnerRepublishesBeforeRecordExpires` | Интервал и TTL задаются конфигурацией |
| E3-8 / псевдоним | Выполнено | `NormalizeAlias`, `DHTKey`, `Storage.Put` | L/put и get; T/dht | Владение псевдонимом локально трактуется как первый принятый владелец |
| E4-1 / модель угроз | Выполнено | `docs/OTCHET_FINAL.md` | D/модель угроз | — |
| E4-2 / TLS в базовом профиле | Неприменимо к выбранному профилю | `session.ClientHandshake`, `ServerHandshake` | T/session, E4-8 | Для продвинутого профиля используется учебный AKE. Адрес bootstrap не задаёт предварительно ожидаемый ключ |
| E4-3 / конфиденциальность | Подтверждена контрольным pcap | `SecureConn.Write`, `encryptTunnelPayloadE2E` | T/session, I/control.pcap | Подтверждённый UUID и результат проверки в I/capture-summary.json |
| E4-4 / целостность | Выполнено | `readNextFrame`, `crypto.Decrypt`, подпись транскрипта | T/`TestT4_4_TamperedServerEphemeral`, `TestT4_5_TamperedCiphertext` | — |
| E4-5 / replay | Выполнено на протестированных уровнях | `SecureConn.readNextFrame`, `History.MarkReceived` | T/`TestT4_7_ReplayRejected`, `TestT5_10_ApplicationMessage` | T/`TestReplayAcrossSessionDoesNotAdvanceCounter` проверяет кадр под прежним ключом |
| E4-6 / DHT через защиту | Выполнено | `Pool.Get`, `Server.Serve`, DHT RPC | T/node и transport, L | — |
| E4-7 / отрицательные сценарии | Выполнено | `AuthenticatedPeer`, `rpc.Client.SendRequest`, `Storage.Put` | T/`TestLookupRejectsUnexpectedSessionPeer`, `TestAuthenticatedRPCRejectsForgedSender`, `TestTunnelCiphertextAuthenticatesDeliveryMetadata`, session и dht | — |
| E4-8 / учебный AKE | Выполнено | `session.ClientHandshake`, `ServerHandshake`, `crypto.DeriveKeys` | T/session | — |
| E5-1 / туннель и TTL | Выполнено | `tunnel.Manager.Add`, `Node.buildTunnel`, `HandleTunnelData` | T/tunnel и node, L/routes | — |
| E5-2 / состояния и подтверждение | Выполнено | `buildTunnel`, `HandleTunnelBuild`, `rebuildDegradedTunnel` | T/`TestT5_7_BuildTunnel`, `TestT5_6_RebuildTunnel` | — |
| E5-3 / ретрансляция | Выполнено | `HandleTunnelData`, `nextHop` | T/`TestT5_8_SendViaTunnel`, L/recovery | — |
| E5-4 / E2E | Выполнено программно | `encryptTunnelPayloadE2E`, `decryptTunnelPayloadE2E` | T/node, I/проверка маркера при наличии трафика | Метаданные маршрута и размеры остаются доступны |
| E5-5 / сообщение | Выполнено | `SendApplicationMessage`, `History.MarkReceived` | T/`TestT5_10_ApplicationMessage`, L/incoming | История ограничена памятью процесса |
| E5-6 / восстановление | Выполнено | `checkOwnedTunnels`, `rebuildDegradedTunnel` | T/`TestT5_6_RebuildTunnel`, L/recovery | — |
| E5-7 / три ретранслятора | Выполнено | `pickRelayers`, `probeRelayer` | T/tunnel, L/routes и logs | — |
| E5-8 / пул | Выполнено | `EnsureTunnelPool`, `NextTunnelForDest` | T/`TestT5_11_TunnelPool`, L/pool_size | — |
| E6-1 / стенд | Выполнено на выбранном масштабе | `experiment.Peer`, `gen_configs.sh` | L/started, configs, logs | 21 узел по ТЗ продвинутого профиля |
| E6-2 / две схемы | Выполнено | `gen_configs.sh` | L/star и ring | — |
| E6-3 / невырожденность | Выполнено в проверенных сериях | `Table`, `experiment.run` | L/tables.json, buckets.json, target_absent; H | — |
| E6-4 / не менее 30 lookup | Выполнено | `measureLookup`, `LookupNode` | L/events.jsonl, H | — |
| E6-5 / работа без seed | Выполнено | `LookupNode`, `GetRecord` | L/after_seed, get | — |
| E6-6 / инъекции отказов | Выполнено | `stop_lookup_candidate`, `run_tunnel`, `Peer.stop` | L/events.jsonl | — |
| E6-7 / tree и multi-seed | Выполнено | `gen_configs.sh`, `Bootstrap` | L/tree и multi-seed | — |
| E6-8 / N=21, k=4 | Выполнено | `gen_configs.sh`, `LoadConfig` | L/manifest, H | — |
| E7-1 / регрессия | Выполнено для проверенной сборки | `Makefile`, автотесты | T | — |
| E7-2 / гипотеза расширения | Выполнено | `orderRelayers`, `experiment.run` | D/методика и H/сопоставление | — |
| E7-3 / переключение конфигурацией | Выполнено | `Config.RelaySelection`, `orderRelayers` | H/random и rating, L/configs | — |
| E7-4 / файлы | Выполнено | `SendFile`, `fileReceiver.receive` | T/`TestFileReceiver`, L/file_verification | — |
| E7-5 / ограниченный IP-underlay | Выполнено | `scripts/isolated_experiment.sh` | I/allowed.txt, denied.txt, restricted.nft | Одна пара блокируется для всех IPv4-пакетов, другая доступна |
| E7-6 / netem | Выполнено | `scripts/isolated_experiment.sh` | experiments/final/netem, network/*/qdisc-after.txt | По пять прогонов baseline, delay, loss, combined |
| E7-7 / профиль | Выполнено | `probeRelayer`, `orderRelayers` | H/сравнение, L/profiles | Подсеть измеряется. Отдельный эффект подсетей текущей выборкой не установлен |
| E7-8 / защита Sybil и Eclipse | Частично | `Contact.Validate`, `Table.AddOrUpdate`, многоточечный bootstrap | D/модель угроз, L/multi-seed и [локальная проверка заполненного bucket](experiments/extra/checks.log) | Во всех пяти повторах сохранены четыре живых контакта после 64 новых заявок. Захват нескольких bucket, независимые пути и ротация ключа не проверялись |
| E8-1 / протокол эксперимента | Выполнено | `experiment.run` | D/методика, L/manifest | — |
| E8-2 / метаданные | Выполнено | `source_info`, `experiment.run` | L/manifest.json | — |
| E8-3 / объём серии | Выполнено для основной серии | `experiment.main`, `run_tunnel` | L/summary.json, H | Разные бинарники анализируются раздельно |
| E8-4 / обработка сырых данных | Выполнено | `summarize_coursework.samples` | H/observations.csv, statistics.csv | Новая выборка в experiments/final |
| E8-5 / статистика | Выполнено | `summarize_coursework.main` | H/statistics.csv | См. E8-4 |
| E8-6 / интерпретация | Выполнено | `OTCHET_FINAL.md` | D и experiments/final/netem | Ограничения выборки указаны |
| E8-7 / квантили | Выполнено | `summarize_coursework.main` | H/statistics.csv, порог 20 | — |
| E8-8 / один фактор | Выполнено для bootstrap и стратегии | `experiment.run`, `--identity-source` | network/*/qdisc-after.txt и experiments/final/netem/statistics.csv | Сопоставлены парные повторы |
| E9-1 / чистый запуск | Выполнено | `README.md`, `experiment.main` | experiments/final/source.tar.gz и results/coursework-v5/clean-smoke | — |
| E9-2 / документы | Выполнено | README, USERGUIDE, ARCHITECTURE, PROTOCOL | D | Обновлено по измерениям. Исторические отчёты отмечены отдельно |
| E9-3 / тестовый комплект | Выполнено | `Makefile`, `go test -race` | T | — |
| E9-4 / прослеживаемость | Выполнено | Эта матрица | D/ACCEPTANCE.md | — |
| E9-5 / записка | Выполнено | `OTCHET_FINAL.md` | D/H | Оценки разброса и n опубликованы |
| E9-6 / слайды и текст | Выполнено как комплект | `ZASHCHITA.odp`, `DOKLAD.md` | D, 12 слайдов | Нужна репетиция выступления студентом |
| E9-7 / CI | Открыто | `Makefile` | T и локальный vet | Нет подтверждённого pipeline |
| E9-8 / архив | Частично | `source_info` и архивы | experiments/final/SHA256SUMS, L/binary_sha256 | Публикация version tag/release |
| E10-1 / версия демонстрации | Частично | `source_info` | L/manifest, experiments/final/source.tar.gz | Финальная защита и tag |
| E10-2 / демо DHT | Частично | `experiment.run` | L/events.jsonl | Живая защита |
| E10-3 / защищённое демо | Частично | `run_tunnel`, `SecureConn` | T, L, I/capture-summary.json | Показать контроль pcap на защите |
| E10-4 / демо восстановления | Частично | `run_tunnel` | L/recovery, T | Живая инъекция преподавателя |
| E10-5 / числа доклада | Выполнено для исторической серии | `summarize_coursework.py`, `DOKLAD.md` | H/CSV и raw | Маркировать версию новых результатов |
| E10-6 / устный разбор | Частично | `DOKLAD.md` | D | Проверяется на защите |
| E10-7 / расширенное демо | Частично | `experiment.py`, `isolated_experiment.sh` | H, L, I | Показать выбранное расширение |
| E10-8 / защита расширения | Частично | `orderRelayers`, `DOKLAD.md` | experiments/final/local | Проверяется на защите |

## Дополнительные критерии ТЗ

| Раздел | Статус | Реализация и проверка | Артефакт и остаток |
|---|---|---|---|
| §10.1 Refresh | Выполнено | `refreshLoop`, `refreshTarget`, `Config.RefreshInterval`, `TestRefreshTargets`, `TestPeriodicRefreshDiscoversNewMember` | T. Один занятый диапазон за тик, при пустой таблице повторяется bootstrap |
| §§9, 11.3 Ожидаемый NodeID | Выполнено для известного контакта и непосредственного отправителя | `AuthenticatedPeer`, `DeliverFrom`, `authenticatedContact`, `validTunnelPredecessor`, `registerTranscript` | T. В bootstrap первый AKE связывает ключ с PONG. Предустановленное доверие к IP seed вне модели |
| §13.2 Файловые пределы и тайм-аут | Выполнено | `SendFile`, `fileReceiver.expire`, `saveReceivedFile`, `TestFileReceiver` | T, L. В измерениях файлы 64 и 512 КиБ |
| §14 Конфигурируемость | Выполнено | `Config.applyDefaults`, `RecordTTL`, `TunnelTTL`, `TestAdvancedConfig` | L/configs, USERGUIDE.md. Независимые timers connect/read/ping перечислены в исходных требованиях |
| §15.2 Служебный объём | Выполнено | `handshakeWrites.Write`, `experiment.run` | L/traffic.json. Отдельно AKE, заголовок кадра, AEAD и категории защищённых записей. В pcap дан TCP payload одного плеча |
| §15.2 Время отказа, обнаружения, автоматического выбора и доставки | Выполнено | `markTunnelDegraded`, `sendApplication`, `run_tunnel` | L/failure_detected, route_switched, recovery. Выбор сделан штатным пулом и связан с ACK по message_id. Физическая остановка ограничена временными метками оркестратора |
| §§15–16 Отрицательные проверки | Выполнено для заявленных сценариев | `Decode`, `SecureConn`, `TestAuthenticatedRPCRejectsForgedSender`, `TestTunnelCiphertextAuthenticatesDeliveryMetadata` | T, I, L. AEAD покрывает ID туннеля, сообщения, тип и номер блока транспортировки |
| §§19–20 Комплект сдачи и библиография | Готов к предъявлению | D и experiments/final | Живые критерии E10 проверяет преподаватель |

## Технические требования этапов 1–2 и замечания

| Раздел источника | Статус | Реализация | Проверка и артефакт | Остаток |
|---|---|---|---|---|
| Этапы 1–2 §§4–6 | Выполнено для основных сценариев | `LoadConfig`, `Pool.Get`, `Server.Serve` | T/transport, L/configs | См. E1-7 по перегрузке |
| Этапы 1–2 §§7–11 | Выполнено | `transport.Encode/Decode`, `protocol.DecodePayload`, `Dispatcher.Dispatch` | T/transport, rpc, node | Реальный входящий кадр проходит через SecureConn после AKE |
| Этапы 1–2 §§12–13 | Выполнено для автоматизированной части | `Conn.WriteFrame/ReadFrame`, `logging.New` | T/`TestT1_5_ArbitrarySplit` включает 100 кадров, T/`TestT1_10_RequestIDCorrelation`, L/logs | Демонстрация преподавателю проверяется отдельно |
| Этапы 1–2 §§15–18 | Выполнено | `LoadOrCreate`, `DeriveNodeID`, `Contact.Validate`, `Table.AddOrUpdate` | T/identity, routing | См. привязку заявлений о контакте в разделе ТЗ §11.3 |
| Этапы 1–2 §§19–24 | Выполнено для тестируемых сценариев | `HandlePing`, `HandleFindNode`, `LookupNode`, `Bootstrap` | T/node и L/events.jsonl | Аутентификация известного NodeID указана отдельно в §11.3 |
| Этапы 1–2 §§25–27 | Выполнено как локальная репетиция | `experiment.run`, CLI | L и чистая репетиция | Живая защита |
| `zam.txt`: LRU и keybucket | Выполнено | `Table.AddOrUpdate`, `Config.KBucketSize` | T/routing и L/configs | — |
| `zam.txt`: критерий lookup, серии и JSON/CSV | Выполнено | `LookupNode`, `measureLookup`, `summarize_coursework.py` | L/events.jsonl и experiments/final/local | Часть старых JSON не содержит ответа цели; эти данные исторические |
| `zam.txt`: живая защита и история Git | Частично | Комплект демонстрации, история репозитория | READINESS.md, DOKLAD.md | Финальный tag, публикация и защита |

### Существенные изменения относительно исторических отчётов

Старый критерий «цель в списке closest» заменён успешным ответом целевого
узла. Для оценки невырожденности добавлены исходное отсутствие цели и
ответы промежуточных узлов. Историческая схема ring образует цепочку
bootstrap-предшественников и не содержит завершающего ребра от seed к
последнему участнику. Текущий STORE выбирает держателей через
итеративный lookup. Пул и резервирование туннелей в более поздней
версии дополняют начальную реализацию одиночного перестроения.
