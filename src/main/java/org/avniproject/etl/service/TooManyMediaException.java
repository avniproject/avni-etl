package org.avniproject.etl.service;

public class TooManyMediaException extends RuntimeException {
    public TooManyMediaException() {
        super("TooManyMedia");
    }
}
