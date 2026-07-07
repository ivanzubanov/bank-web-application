import re
import json
import uuid
import pytest
import httpx
import asyncio
from decimal import Decimal
from aiokafka import AIOKafkaConsumer


AUTH_URL = "http://auth_app:8000"
WALLET_URL = "http://wallet_app:8001"
MAILHOG_URL = "http://mailhog:8025"
KAFKA_BOOTSTRAP_SERVERS = "kafka:9094"


async def fetch_otp_from_mailhog(email: str) -> str:
    async with httpx.AsyncClient() as client:
        for _ in range(5):
            response = await client.get(f"{MAILHOG_URL}/api/v2/messages")
            assert response.status_code == 200
            messages = response.json().get("items", [])

            for msg in messages:
                recipients = [f"{t['Mailbox']}@{t['Domain']}" for t in msg.get("To", [])]
                if email in recipients:
                    body = msg.get("Content", {}).get("Body", "")
                    otp_match = re.search(r"\b\d{6}\b", body)
                    if otp_match:
                        return otp_match.group(0)
            await asyncio.sleep(1)
    raise RuntimeError(f"OTP-код для {email} не найден в MailHog")


@pytest.mark.asyncio
async def test_bank_system_e2e_flow():
    async with httpx.AsyncClient() as client:

        # registration & otp

        nikita_email = "nikita@bank.com"
        vanya_email = "vanya@bank.com"
        password = "SecurePassword123!"

        reg_nikita = await client.post(f"{AUTH_URL}/auth/register", json={
            "email": nikita_email,
            "password": password,
            "username": "nikita",
            "phone": "+375292222222",
            "birth_date": "2000-01-01",
            "first_name": "Nikita",
            "last_name": "Beatmaker"
        })
        assert reg_nikita.status_code in [200, 201]
        nikita_id = reg_nikita.json()["id"]

        reg_vanya = await client.post(f"{AUTH_URL}/auth/register", json={
            "email": vanya_email,
            "password": password,
            "username": "vanya",
            "phone": "+375293333333",
            "birth_date": "1999-12-31",
            "first_name": "Ivan",
            "last_name": "Ivanov"
        })
        assert reg_vanya.status_code in [200, 201]
        vanya_id = reg_vanya.json()["id"]

        nikita_otp = await fetch_otp_from_mailhog(nikita_email)
        verify_nikita = await client.post(f"{AUTH_URL}/auth/verify-otp",
                                          json={"user_id": nikita_id, "code": nikita_otp})

        vanya_otp = await fetch_otp_from_mailhog(vanya_email)
        verify_vanya = await client.post(f"{AUTH_URL}/auth/verify-otp",
                                         json={"user_id": vanya_id, "code": vanya_otp})
        assert verify_vanya.status_code == 200

        # login & authentication

        login_nikita = await client.post(f"{AUTH_URL}/auth/login", json={"email": nikita_email, "password": password})
        assert login_nikita.status_code == 200
        nikita_tokens = login_nikita.json()
        assert "access_token" in nikita_tokens

        assert len(nikita_tokens["access_token"].split(".")) == 3

        login_vanya = await client.post(f"{AUTH_URL}/auth/login", json={"email": vanya_email, "password": password})
        vanya_tokens = login_vanya.json()

        login_admin = await client.post(f"{AUTH_URL}/auth/login",
                                        json={"email": "admin@bank.com", "password": "AdminPassword123!"})
        assert login_admin.status_code == 200
        admin_token = login_admin.json()["access_token"]

        # admin change commission

        headers_admin = {"Authorization": f"Bearer {admin_token}"}

        res_comm_exchange = await client.put(f"{WALLET_URL}/admin/commissions", headers=headers_admin,
                                             json={"operation_type": "EXCHANGE", "rate": "0.0150"})
        assert res_comm_exchange.status_code == 200

        res_comm_transfer = await client.put(f"{WALLET_URL}/admin/commissions", headers=headers_admin,
                                             json={"operation_type": "TRANSFER", "rate": "0.0200"})
        assert res_comm_transfer.status_code == 200

        # wallet

        headers_nikita = {"Authorization": f"Bearer {nikita_tokens['access_token']}"}

        accounts_res = await client.get(f"{WALLET_URL}/wallet/accounts", headers=headers_nikita)
        nikita_accounts = accounts_res.json()
        rub_account = next(acc for acc in nikita_accounts if acc["currency"] == "RUB")
        usd_account = next(acc for acc in nikita_accounts if acc["currency"] == "USD")

        deposit_res = await client.post(
            f"{WALLET_URL}/wallet/deposit",
            headers=headers_nikita,
            json={"account_id": rub_account["id"], "amount": "10000.00", "idempotency_key": str(uuid.uuid4())}
        )
        assert deposit_res.status_code == 200

        exchange_res = await client.post(
            f"{WALLET_URL}/wallet/exchange",
            headers=headers_nikita,
            json={"from_account_id": rub_account["id"], "to_account_id": usd_account["id"], "amount": "9000.00",
                  "idempotency_key": str(uuid.uuid4())}
        )
        assert exchange_res.status_code == 200

        rub_balance_check = await client.get(f"{WALLET_URL}/wallet/accounts", headers=headers_nikita)
        nikita_rub_balance = Decimal(
            next(acc for acc in rub_balance_check.json() if acc["currency"] == "RUB")["balance"])
        assert nikita_rub_balance == Decimal("10000.00") - Decimal("9135.00")

        headers_vanya = {"Authorization": f"Bearer {vanya_tokens['access_token']}"}
        vanya_accounts_res = await client.get(f"{WALLET_URL}/wallet/accounts", headers=headers_vanya)
        vanya_usd_account = next(acc for acc in vanya_accounts_res.json() if acc["currency"] == "USD")

        p2p_idempotency_key = str(uuid.uuid4())
        headers_p2p = {**headers_nikita, "X-Idempotency-Key": p2p_idempotency_key}

        transfer_res = await client.post(
            f"{WALLET_URL}/wallet/transfer",
            headers=headers_p2p,
            json={"sender_account_id": usd_account["id"], "receiver_account_id": vanya_usd_account["id"],
                  "amount": "50.00"}
        )
        assert transfer_res.status_code == 200

        # Kafka & Redis

        transfer_repeat_res = await client.post(
            f"{WALLET_URL}/wallet/transfer",
            headers=headers_p2p,
            json={"sender_account_id": usd_account["id"], "receiver_account_id": vanya_usd_account["id"],
                  "amount": "50.00"}
        )
        assert transfer_repeat_res.status_code == 200

        vanya_balance_check = await client.get(f"{WALLET_URL}/wallet/accounts", headers=headers_vanya)
        vanya_usd_balance = Decimal(
            next(acc for acc in vanya_balance_check.json() if acc["currency"] == "USD")["balance"])
        assert vanya_usd_balance == Decimal("50.00")

        consumer = AIOKafkaConsumer(
            "transaction_receipts",
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            auto_offset_reset="earliest",
            enable_auto_commit=True
        )
        await consumer.start()

        received_receipts = []
        try:
            for _ in range(10):
                msg_pack = await consumer.getmany(timeout_ms=1000)
                for tp, messages in msg_pack.items():
                    for msg in messages:
                        payload = json.loads(msg.value.decode("utf-8"))
                        received_receipts.append(payload)
                if len(received_receipts) >= 3:
                    break
        finally:
            await consumer.stop()

        assert len(received_receipts) >= 3
        types_of_transactions = [r.get("type") for r in received_receipts]
        assert "DEPOSIT" in types_of_transactions
        assert "EXCHANGE" in types_of_transactions
        assert "TRANSFER" in types_of_transactions

        # mass mail send

        mass_mail_res = await client.post(
            f"{AUTH_URL}/admin/mass-mail",
            headers=headers_admin,
            json={"subject": "Важное уведомление банка", "body": "Уважаемый клиент, плановые работы завершены."}
        )
        assert mass_mail_res.status_code == 200

        await asyncio.sleep(2)
        mailhog_check = await client.get(f"{MAILHOG_URL}/api/v2/messages")
        all_emails = mailhog_check.json().get("items", [])

        subjects = [msg["Content"]["Headers"]["Subject"][0] for msg in all_emails if
                    "Subject" in msg["Content"]["Headers"]]
        assert any("Важное уведомление банка" in subj for subj in subjects)