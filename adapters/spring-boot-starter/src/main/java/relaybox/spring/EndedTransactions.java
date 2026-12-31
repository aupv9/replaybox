package relaybox.spring;

import java.util.Collections;
import java.util.Set;
import java.util.WeakHashMap;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.transaction.ConfigurableTransactionManager;
import org.springframework.transaction.TransactionExecution;
import org.springframework.transaction.TransactionExecutionListener;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * Knows the transactions that are committing, or over. Spring still calls them active while it
 * runs what was registered for afterCommit, but whatever is written then may be lost.
 */
class EndedTransactions implements TransactionExecutionListener, SmartInitializingSingleton {
    /** The ConnectionHolder of each. Spring creates a new one for every transaction. */
    private static final Set<Object> ENDED =
            Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));

    private final DataSource dataSource;
    private final ObjectProvider<ConfigurableTransactionManager> managers;

    EndedTransactions(
            DataSource dataSource, ObjectProvider<ConfigurableTransactionManager> managers) {
        this.dataSource = dataSource;
        this.managers = managers;
    }

    static boolean contains(Object connectionHolder) {
        return ENDED.contains(connectionHolder);
    }

    @Override
    public void afterSingletonsInstantiated() {
        managers.stream().forEach(manager -> manager.addListener(this));
    }

    @Override
    public void beforeCommit(TransactionExecution transaction) {
        end(transaction);
    }

    @Override
    public void beforeRollback(TransactionExecution transaction) {
        end(transaction);
    }

    private void end(TransactionExecution transaction) {
        // Not at the end of a savepoint, the transaction around it goes on.
        if (transaction.isNewTransaction()) {
            Object holder = TransactionSynchronizationManager.getResource(dataSource);
            if (holder != null) {
                ENDED.add(holder);
            }
        }
    }
}
