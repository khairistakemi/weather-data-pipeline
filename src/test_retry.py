
from prefect import flow, task, get_run_logger

attempts = 0


@task(
    name="Retry Simulation Test",
    retries=3,
    retry_delay_seconds=5,
)
def simulate_failure():
    global attempts
    attempts += 1

    logger = get_run_logger()
    logger.info(f"Percobaan ke-{attempts}")

    if attempts == 1:
        logger.error("Simulasi error: koneksi database terputus!")
        raise RuntimeError("Simulated connection failure")

    logger.info("Task berhasil setelah retry.")
    return "Retry berhasil"


@flow(name="weather-retry-test", log_prints=True)
def retry_test():
    logger = get_run_logger()
    logger.info("Memulai pengujian retry.")

    result = simulate_failure()

    logger.info(f"Hasil pengujian: {result}")
    return result


if __name__ == "__main__":
    retry_test()
