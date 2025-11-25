
---

# **Databricks Widgets – Short Notes**

Databricks widgets are used to add parameters to notebooks so the same notebook can be reused with different inputs. Widgets appear at the top of the notebook and accept only string values. They are commonly used for parameterized dashboards, interactive analysis, and running notebooks with dynamic inputs.

---

## **Types of Widgets**

Databricks supports four types:

* **text** – free-form text input
* **dropdown** – select one value from a list
* **combobox** – type a value or choose from list
* **multiselect** – select multiple values

---

## **Creating Widgets**

### **Using the UI**

You can add widgets from **Edit → Add parameter**.
The dialog lets you specify:

* widget name
* label (optional)
* type
* default value
* allowed values

Widgets show up right below the toolbar.

---

## **Using Code**

Widgets can also be created programmatically using `dbutils.widgets`.

### **Python Example**

```python
dbutils.widgets.dropdown(
    "state",
    "CA",
    ["CA", "IL", "MI", "NY", "OR", "VA"]
)
```

---

## **Useful Widget Commands (Python)**

```python
dbutils.widgets.get("state")        # Get the current value
dbutils.widgets.getAll()            # Get all widget values
dbutils.widgets.remove("state")     # Remove one widget
dbutils.widgets.removeAll()         # Remove all widgets
```

> **Note:** If you remove a widget inside a cell, you cannot recreate it again in the same cell.

---

## **Using Widgets in SQL**

Databricks Runtime **15.2+** supports parameter markers in SQL.

```sql
SHOW TABLES IN IDENTIFIER(:database)
```

### **SQL Query Using Dropdown + Text Widgets**

```sql
SELECT *
FROM IDENTIFIER(:database || '.' || :table)
WHERE col = :filter_value
LIMIT 100
```

---

## **Widget Execution Behaviors**

* **Run Notebook** – reruns the entire notebook
* **Run Accessed Commands** – reruns only cells that reference that widget (default; SQL cells not rerun)
* **Do Nothing** – no automatic execution

Widgets can be pinned, reordered, and resized. Layout is saved with the notebook.

---

## **Widgets in Dashboards**

When a widget-enabled notebook is added to a dashboard:

* All widgets appear at the top
* After changing values, click **Update** to refresh the dashboard

---

## **Using Widgets with `%run`**

You can pass parameters to another notebook like this:

```bash
%run /path/to/notebook $X="10" $Y="1"
```

If parameters are not passed, default widget values are used.

---

## **Notes & Limitations**

* Widgets accept **only string values**
* Layout is not reset by `removeAll()` — must reset from widget settings
* In SQL warehouses, widgets must be created **only through UI**
* **ipywidgets** are supported in DBR **11.3+**

---