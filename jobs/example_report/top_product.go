package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os/exec"
)

func main() {
	out, err := exec.Command("cronflow", "xcom", "pull", "rows", "--task", "extract").Output()
	if err != nil {
		log.Fatal(err)
	}
	var rows []struct {
		Product string
		Amount  int
	}
	if err := json.Unmarshal(out, &rows); err != nil {
		log.Fatal(err)
	}
	top := rows[0]
	for _, r := range rows {
		if r.Amount > top.Amount {
			top = r
		}
	}
	fmt.Println("Top product:", top.Product)
	if err := exec.Command("cronflow", "xcom", "push", "top", top.Product).Run(); err != nil {
		log.Fatal(err)
	}
}
