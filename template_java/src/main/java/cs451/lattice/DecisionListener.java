package cs451.lattice;

public interface DecisionListener {                 //Equivalent to our deliver interface, just  adopted for the purpose of Lattice Agreement
    void decide(int slot, int[] decision);
}
