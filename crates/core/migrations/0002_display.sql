ALTER TABLE rooms ADD COLUMN room_label TEXT CHECK(length(room_label) BETWEEN 1 AND 64);
ALTER TABLE peers ADD COLUMN device_name TEXT CHECK(length(device_name) BETWEEN 1 AND 64);
ALTER TABLE peers ADD COLUMN terminal_app TEXT CHECK(length(terminal_app) BETWEEN 1 AND 64);
ALTER TABLE peers ADD COLUMN cli_name TEXT CHECK(length(cli_name) BETWEEN 1 AND 64);
ALTER TABLE peers ADD COLUMN label TEXT CHECK(length(label) BETWEEN 1 AND 64);
