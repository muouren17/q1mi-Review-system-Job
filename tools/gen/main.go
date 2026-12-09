package main

import (
	"fmt"

	"review-job/internal/data/model"

	"gorm.io/gen"
)

func main() {
	if len(model.Models) == 0 {
		fmt.Println("No GORM models registered. Skipping query generation.")
		return
	}

	generator := gen.NewGenerator(gen.Config{
		OutPath: "./internal/data/query",
	})
	generator.ApplyBasic(model.Models...)
	generator.Execute()
}
