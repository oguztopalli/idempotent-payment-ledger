package com.oguztopalli.paymentledger.domain;

import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

public interface AccountRepository extends JpaRepository<Account, UUID> {

    /**
     * Acquires pessimistic write locks (SELECT ... FOR UPDATE) in strictly ascending UUID order
     * so concurrent bidirectional transfers (A->B and B->A) never form a lock cycle (deadlock).
     */
    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT a FROM Account a WHERE a.id IN :ids ORDER BY a.id ASC")
    List<Account> findAllByIdInOrderByIdAscForUpdate(@Param("ids") Collection<UUID> ids);
}
