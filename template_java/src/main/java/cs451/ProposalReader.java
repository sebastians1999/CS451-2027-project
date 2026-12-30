package cs451;

import java.io.BufferedReader;
import java.io.Closeable;
import java.io.FileReader;
import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

final class ProposalReader implements Closeable {
    private final BufferedReader reader;

    ProposalReader(String configPath) throws IOException {
        this.reader = new BufferedReader(new FileReader(configPath));
        reader.readLine();
    }

    Set<Integer> next() throws IOException {
        String line = reader.readLine();
        if (line == null) {
            return null;
        }
        Set<Integer> proposal = new HashSet<>();
        for (String value : line.trim().split(" ")) {
            proposal.add(Integer.parseInt(value));
        }
        return proposal;
    }

    @Override
    public void close() throws IOException {
        reader.close();
    }
}
