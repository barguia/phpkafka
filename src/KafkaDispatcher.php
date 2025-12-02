<?php

namespace Barguia\PhpRdkafka;

use RdKafka\Conf;
use RdKafka\Producer;

class KafkaDispatcher
{
    private Producer $producer;
    private ConfiguracaoDefault $config;

    public function __construct(array $config = array())
    {
        $this->config = new ConfiguracaoDefault($config);
        $this->producer = new Producer($this->configuracao());
    }

    private function configuracao(): Conf
    {
        $conf = new Conf();
        $conf->setErrorCb(function ($kafka, $err, $reason) {
            error_log("Kafka error: " . rd_kafka_err2str($err) . " (reason: $reason)");
            throw new \Exception(sprintf("Kafka error: %s (reason: %s)\n", rd_kafka_err2str($err), $reason));
        });
        $conf->setDrMsgCb(function ($kafka, $message) {
            if ($message->err) {
                error_log("Falha ao entregar mensagem: " . rd_kafka_err2str($message->err));
                throw new \Exception(sprintf("Kafka error: %s", rd_kafka_err2str($message->err)));
            }
        });
        $this->config->setConfiguracao($conf);

        return $conf;
    }

    /**
     * Retorna o Producer 
     * Caso necessário implementar alguma funcionalidade nao presente na classe
     * Ex.: Criar tópicos manualmente, configurar particionamento específico,
     *      Métodos avançados do producer nao expostos
     */
    public function getProducer(): Producer
    {
        return $this->producer;
    }

    public function send(string $topic, $value, string $key = '', ?array $headers = []): bool
    {
        $topico = $this->producer->newTopic($topic);

        $topico->producev(
            RD_KAFKA_PARTITION_UA,
            0,
            serialize($value),
            $key,
            $headers
        );

        return $this->flushAndPoll();
    }

    /**
     * Envia várias mensagens em batch
     *
     * @param string $topic
     * @param array $messages Array de ['value' => mixed, 'key' => string, 'headers' => array]
     * @return bool
     */
    public function sendBatch(string $topic, array $messages): bool
    {
        $topicHandle = $this->producer->newTopic($topic);

        foreach ($messages as $msg) {
            $topicHandle->producev(
                RD_KAFKA_PARTITION_UA,
                0,
                serialize($msg['value']),
                $msg['key'] ?? '',
                $msg['headers'] ?? []
            );
        }

        return $this->flushAndPoll();
    }

    /**
     * Faz poll e flush com retries, garantindo entrega
     */
    private function flushAndPoll(): bool
    {
        // Poll inicial para processar DR
        for ($i = 0; $i < 20; $i++) {
            $this->producer->poll(50);
        }

        $flushRetries = 10;
        $flushTimeoutMs = 10000;
        $remaining = 0;

        for ($i = 0; $i < $flushRetries; $i++) {
            $remaining = $this->producer->flush($flushTimeoutMs);
            if ($remaining === 0) {
                break;
            }
            trigger_error("Tentativa {$i} de flush: {$remaining} mensagens ainda não entregues", E_USER_WARNING);
            $this->producer->poll(100);
        }

        if ($remaining > 0) {
            throw new \RuntimeException("Não foi possível entregar todas as mensagens. {$remaining} mensagens podem ter sido perdidas.");
        }

        return true;
    }
}
