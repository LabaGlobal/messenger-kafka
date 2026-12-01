<?php

declare(strict_types=1);

namespace Koco\Kafka\Tests\Unit\Messenger;

use Koco\Kafka\Messenger\KafkaTransportFactory;
use Koco\Kafka\RdKafka\RdKafkaFactory;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use RdKafka\KafkaConsumer;
use RdKafka\TopicPartition;
use Symfony\Component\Messenger\Transport\Serialization\SerializerInterface;
use Symfony\Component\Messenger\Transport\TransportInterface;

class KafkaTransportFactoryTest extends TestCase
{
    /** @var LoggerInterface */
    private $factory;

    /** @var SerializerInterface */
    private $serializerMock;

    protected function setUp(): void
    {
        /** @var LoggerInterface $logger */
        $logger = $this->createMock(LoggerInterface::class);

        $this->factory = new KafkaTransportFactory(new RdKafkaFactory(), $logger);

        $this->serializerMock = $this->createMock(SerializerInterface::class);
    }

    public function testSupports(): void
    {
        self::assertTrue($this->factory->supports('kafka://my-local-kafka:9092', []));
        self::assertTrue($this->factory->supports('kafka+ssl://my-staging-kafka:9093', []));
        self::assertTrue($this->factory->supports('kafka+ssl://prod-kafka-01:9093,kafka+ssl://prod-kafka-01:9093,kafka+ssl://prod-kafka-01:9093', []));
    }

    public function testCreateTransport(): void
    {
        $transport = $this->factory->createTransport(
            'kafka://my-local-kafka:9092',
            [
                'flushTimeout' => 10000,
                'topic' => [
                    'name' => 'kafka',
                ],
                'kafka_config' => [
                ],
            ],
            $this->serializerMock,
        );

        self::assertInstanceOf(TransportInterface::class, $transport);
    }

    /**
     * @dataProvider provideRebalancePreservesAssignmentStrategyCases
     */
    public function testRebalancePreservesAssignmentStrategy(bool $cooperative, int $error, string $method): void
    {
        $partitions = [new TopicPartition('events', 0)];
        $consumer = $this->createMock(KafkaConsumer::class);
        $consumer->expects(self::once())->method($method)
            ->with(!$cooperative && RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS === $error ? null : $partitions);
        foreach (['assign', 'incrementalAssign', 'incrementalUnassign'] as $otherMethod) {
            if ($otherMethod !== $method) {
                $consumer->expects(self::never())->method($otherMethod);
            }
        }

        $reflection = new \ReflectionMethod(KafkaTransportFactory::class, 'createRebalanceCb');
        if (\PHP_VERSION_ID < 80100) {
            $reflection->setAccessible(true);
        }
        $callback = $reflection->invoke($this->factory, new NullLogger(), $cooperative);
        $callback($consumer, $error, $partitions);
    }

    public static function provideRebalancePreservesAssignmentStrategyCases(): iterable
    {
        yield 'cooperative assign' => [true, RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS, 'incrementalAssign'];
        yield 'cooperative revoke' => [true, RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS, 'incrementalUnassign'];
        yield 'eager assign' => [false, RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS, 'assign'];
        yield 'eager revoke' => [false, RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS, 'assign'];
    }
}
