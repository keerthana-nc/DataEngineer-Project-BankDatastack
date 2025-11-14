-- SERIAL is a special type that automatically generates a unique number for each row
CREATE TABLE customer ( 
    ID SERIAL PRIMARY KEY,
    NAME VARCHAR(255) NOT NULL, 
    EMAIL VARCHAR(255) NOT NULL, 
    CREATED_AT TIMESTAMP DEFAULT CURRENT_TIMESTAMP, 
    UPDATED_AT TIMESTAMP DEFAULT CURRENT_TIMESTAMP 
);

-- ON DELETE CASCADE means that if the customer is deleted, the account will be deleted
-- CHECK is a constraint that ensures the balance is not negative
-- DEFAULT 'USD' means that the currency will be USD if not specified
-- DEFAULT 0 means that the balance will be 0 if not specified
CREATE TABLE ACCOUNTS(
    ID SERIAL PRIMARY KEY, 
    CUSTOMER_ID INT NOT NULL REFERENCES customer(ID) ON DELETE CASCADE,
    BALANCE DECIMAL(10, 2) NOT NULL DEFAULT 0 CHECK (BALANCE >= 0),
    CURRENCY VARCHAR(3) NOT NULL DEFAULT 'USD',
    CREATED_AT TIMESTAMP DEFAULT CURRENT_TIMESTAMP, 
    UPDATED_AT TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ON DELETE CASCADE means that if the account is deleted, the transaction will be deleted
-- TXN_TYPE is the type of transaction, it can be 'DEPOSIT', 'WITHDRAWAL', 'TRANSFER'
-- CHECK is a constraint that ensures the amount is not negative
-- DEFAULT 'COMPLETED' means that the status will be 'COMPLETED' if not specified
CREATE TABLE TRANSACTIONS(
    ID SERIAL PRIMARY KEY, 
    ACCOUNT_ID INT NOT NULL REFERENCES ACCOUNTS(ID) ON DELETE CASCADE,
    TXN_TYPE VARCHAR(255) NOT NULL,
    AMOUNT DECIMAL(10, 2) NOT NULL CHECK (AMOUNT > 0),
    RELATED_ACCOUNT_ID INT NOT NULL, 
    STATUS VARCHAR(20) NOT NULL DEFAULT 'COMPLETED',
    CREATED_AT TIMESTAMP DEFAULT CURRENT_TIMESTAMP, 
    UPDATED_AT TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);