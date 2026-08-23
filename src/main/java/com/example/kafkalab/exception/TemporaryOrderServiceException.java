package com.example.kafkalab.exception;

public class TemporaryOrderServiceException extends RuntimeException {

    public TemporaryOrderServiceException(String message) {
        super(message);
    }
}