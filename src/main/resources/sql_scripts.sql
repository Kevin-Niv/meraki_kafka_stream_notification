CREATE TABLE subscriber_table (
id                VARCHAR(64) PRIMARY KEY,         -- customerNo
sms_email_alert   VARCHAR(10),                     -- e.g. 'SMS','EMAIL','BOTH','NONE'
all_accounts      VARCHAR(3),                      -- 'YES' or 'NO'
account_number    VARCHAR(254),                            -- delimited list when ALL_ACCOUNTS = 'YES'
trans_type        VARCHAR(32),
email             VARCHAR(254),
sms_trigger_amt   NUMERIC(18,2),                   -- threshold for SMS trigger, if any
mobile_number     VARCHAR(32),
waive_charge      VARCHAR(3),                      -- 'YES' / 'NO'
charge_code       VARCHAR(32),
subscriber_status VARCHAR(16)                      -- e.g. 'ACTIVE','INACTIVE'
);


-- INSERT SAMPLE DATA
-- =========================================================
INSERT INTO subscriber_table (
    id, sms_email_alert, all_accounts, account_number, trans_type, email,
    sms_trigger_amt, mobile_number, waive_charge, charge_code, subscriber_status
) VALUES
-- 1) Has ALL accounts; list provided in ACCOUNT_NUMBER
('2335439', 'BOTH', 'NO',
 '1293210830,1293210021',
 'BOTH', 'customer1@example.com',
 1, '+254700000001', 'NO', 'STD', 'ACTIVE');

select * from subscriber_table;