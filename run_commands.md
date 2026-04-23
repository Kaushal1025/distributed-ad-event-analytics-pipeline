# Run Commands

## Start Kafka

```bash
docker compose up -d

## Generate batch data

```bash
python src/generate_data.py

Run batch Spark analytics
python src/process_events.py

Start Spark streaming
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
export PATH=$JAVA_HOME/bin:$PATH
python src/streaming_events.py

Start Kafka producer (new terminal)
python kafka/producer.py

Stop Kafka
docker compose down