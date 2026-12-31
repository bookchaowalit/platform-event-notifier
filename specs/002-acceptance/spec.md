# SPEC-002 เกณฑ์รับงานของตัวแจ้งเตือน

เกณฑ์รับงานของสิ่งที่ใช้อยู่จริง เขียนย้อนหลัง 2026-12-31 จาก `PRODUCT.md` และการทดสอบที่มี ไม่ได้เพิ่มความต้องการใหม่

พฤติกรรมเต็มอยู่ใน [SPEC-001](../001-event-notifier/spec.md)

## เกณฑ์รับงาน (acceptance criteria)

| ข้อ | ต้องเป็นจริง | พิสูจน์ด้วย |
|---|---|---|
| AC-01 | event ที่ตรงเงื่อนไขถูกแจ้ง และทุก offset ถูกบันทึก | `tests/test_consumer.py`: "test_notifies_matching_events_and_commits_every_offset" |
| AC-02 | เรื่องเงินแจ้งจาก topic ของเงินเท่านั้น | `tests/test_rules.py`: "test_commerce_alerts_only_come_from_the_commerce_topic" |
| AC-03 | สกุลเงินที่ไม่มีทศนิยมแสดงถูก | `tests/test_rules.py`: "test_zero_decimal_currency" |
| AC-04 | ยอดเติมเงินไม่ตรงต้องแจ้ง | `tests/test_rules.py`: "test_credits_mismatch_alert" |
| AC-05 | ยังไม่ได้รับใบตอบรับ ไม่เลื่อน offset | `tests/test_kafka_delivery.py`: "test_outbox_offset_waits_for_the_matching_receipt" |
| AC-06 | ไม่ส่งไปที่อยู่ที่ไม่ใช่ https | `tests/test_outbox.py`: "test_outbox_refuses_a_non_https_origin_without_calling_token_provider" |
| AC-07 | รายงานข้อผิดพลาดไม่มีรหัสผ่านหรือ token | `tests/test_sentry.py`: "test_scrub_removes_url_passwords_tokens_and_jwts" |
| AC-08 | ไม่มี event ก็จบรอบอย่างปกติ | `tests/test_consumer.py`: "test_idle_group_ends_run_cleanly" |

## นอกขอบเขต

การแก้รายการเงิน ตัวแจ้งเตือนบอกอย่างเดียว
