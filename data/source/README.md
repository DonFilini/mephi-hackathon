# Исходный датасет задания

`Telecom_Network_Data_Data_Engineer.csv` — оригинальный синтетический CSV из задания МИФИ, скачан без изменений.

Источник: https://drive.google.com/file/d/1QKGV136Ukwb_ar7CZxSloWmPj_Tsc-6k/view?usp=drive_link

SHA-256: `fbcda0dafb37188791ed5c2aebea5dbbf1be3b33c4083b1a2969790140f13b01`.

3 605 строк, 5 башен, 721 час (2025-01-01 00:00:00 — 2025-01-31 00:00:00). Схема: timestamp,tower_id,users_connected,download_speed,upload_speed,latency,weather,congestion.

Данные самого файла не изменяются. Дополнительные входные файлы создаются генератором с фиксированным значением `seed=42` и маркируются в Silver.
