-- What a login has used: the last percentages, and tokens and dollars per UTC day.
CREATE TABLE usage_windows (
    ns text, secret text, key text, win text,
    percent double precision NOT NULL,
    resets_at timestamptz NOT NULL,
    at timestamptz NOT NULL,
    PRIMARY KEY (ns, secret, key, win)
);
CREATE TABLE counter_days (
    day date, name text, labels text[],
    value double precision NOT NULL,
    PRIMARY KEY (day, name, labels)
);
