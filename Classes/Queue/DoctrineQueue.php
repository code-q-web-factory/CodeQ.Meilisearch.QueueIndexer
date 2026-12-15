<?php

declare(strict_types=1);

namespace CodeQ\Meilisearch\QueueIndexer\Queue;

use Flowpack\JobQueue\Common\Queue\Message;
use Flowpack\JobQueue\Doctrine\Queue\DoctrineQueue as FlowpackDoctrineQueue;

/**
 * The Doctrine queue, extended by what a worker needs to recover the messages
 * of a worker that died.
 *
 * The backend never times a reservation out and offers no way to list reserved
 * messages, so a message whose worker died stays "reserved" for good. A worker
 * that holds the worker lock knows that no other worker is alive, reads the
 * reserved messages and puts them back.
 */
class DoctrineQueue extends FlowpackDoctrineQueue
{
    /**
     * Try to become the one worker that may recover reserved messages.
     *
     * The lock belongs to the database session. The database server releases it
     * when the connection ends, also when the worker is killed, so it never has
     * to be cleaned up. A worker that reconnects after a lost connection no
     * longer holds it.
     *
     * Returns false while another worker holds the lock, and always on a database
     * other than MySQL or MariaDB.
     *
     * @throws \Doctrine\DBAL\Exception
     */
    public function acquireWorkerLock(): bool
    {
        if ($this->connection->getDatabasePlatform()->getName() !== 'mysql') {
            return false;
        }

        // GET_LOCK names count for the whole server and may be 64 characters long:
        // the database name keeps two installations on one server apart, the hash
        // keeps the name short.
        $lockName = 'codeq_queue_worker_' . md5($this->connection->getDatabase() . '.' . $this->tableName);

        return (int)$this->connection->fetchOne('SELECT GET_LOCK(:name, 0)', ['name' => $lockName]) === 1;
    }

    /**
     * @return Message[]
     * @throws \Doctrine\DBAL\Exception
     * @throws \JsonException
     */
    public function findReservedMessages(): array
    {
        $rows = $this->connection->createQueryBuilder()
            ->select('*')
            ->from($this->connection->quoteIdentifier($this->tableName))
            ->where('state = :state')
            ->setParameter('state', 'reserved')
            ->orderBy('id')
            ->execute()
            ->fetchAllAssociative();

        return array_map(fn (array $row): Message => $this->getMessageFromRow($row), $rows);
    }
}
