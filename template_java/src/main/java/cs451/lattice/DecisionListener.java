package cs451.lattice;

import java.util.Set;

public interface DecisionListener {                 //Equivalent to our deliver interface, just  adopted for the purpose of Lattice Agreement
    void decide(int slot, Set<Integer> decision);
}
